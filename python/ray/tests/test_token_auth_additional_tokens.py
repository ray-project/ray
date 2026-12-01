"""End-to-end tests for RAY_AUTH_ADDITIONAL_TOKENS_PATH scoped tokens."""

import os
import secrets
import subprocess
import sys
import time

import pytest
import requests

import ray
from ray._common.network_utils import build_address, find_free_port
from ray._common.test_utils import wait_for_condition
from ray._private.authentication.authentication_constants import (
    TOKEN_SCOPE_FORBIDDEN_MESSAGE,
)
from ray._private.authentication_test_utils import (
    authentication_env_guard,
    clear_auth_token_sources,
    reset_auth_token_state,
    set_auth_mode,
    set_env_auth_token,
    write_additional_tokens_file,
)
from ray.cluster_utils import Cluster

FULL_ACCESS_TOKEN = secrets.token_hex(32)
METRICS_TOKEN = secrets.token_hex(32)


def _bearer(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture(scope="module")
def cluster_with_additional_tokens(tmp_path_factory):
    """One cluster for the module: no test changes its state."""
    tokens_path = tmp_path_factory.mktemp("tokens") / "additional_tokens.json"
    write_additional_tokens_file(
        tokens_path,
        {
            "operator": ("full-access", FULL_ACCESS_TOKEN),
            "podmonitor": ("metrics", METRICS_TOKEN),
        },
    )
    with authentication_env_guard():
        clear_auth_token_sources(remove_default=True)
        set_auth_mode("token")
        set_env_auth_token(secrets.token_hex(32))
        os.environ["RAY_AUTH_ADDITIONAL_TOKENS_PATH"] = str(tokens_path)
        reset_auth_token_state()

        client_server_port = find_free_port()
        cluster = Cluster()
        head = cluster.add_node(
            dashboard_agent_listen_port=find_free_port(),
            ray_client_server_port=client_server_port,
        )
        try:
            context = ray.init(address=cluster.address)
            yield {
                "dashboard_url": f"http://{context.address_info['webui_url']}",
                "metrics_url": "http://"
                + build_address(head.node_ip_address, head.metrics_export_port)
                + "/metrics",
                "client_address": f"ray://127.0.0.1:{client_server_port}",
            }
        finally:
            ray.shutdown()
            cluster.shutdown()
            reset_auth_token_state()


def test_metrics_token_scrapes_metrics_but_not_the_dashboard(
    cluster_with_additional_tokens,
):
    urls = cluster_with_additional_tokens

    def scrape_succeeds():
        response = requests.get(
            urls["metrics_url"], headers=_bearer(METRICS_TOKEN), timeout=10
        )
        return response.status_code == 200 and "ray_" in response.text

    wait_for_condition(scrape_succeeds, timeout=60)

    unknown = requests.get(
        urls["metrics_url"], headers=_bearer("unknown-token"), timeout=10
    )
    assert unknown.status_code == 403

    dashboard = requests.get(
        f"{urls['dashboard_url']}/api/jobs/",
        headers=_bearer(METRICS_TOKEN),
        timeout=10,
    )
    assert dashboard.status_code == 403
    assert dashboard.text == TOKEN_SCOPE_FORBIDDEN_MESSAGE


def test_full_access_token_submits_a_job_over_http(cluster_with_additional_tokens):
    dashboard_url = cluster_with_additional_tokens["dashboard_url"]
    response = requests.post(
        f"{dashboard_url}/api/jobs/",
        json={"entrypoint": "echo additional-token-job"},
        headers=_bearer(FULL_ACCESS_TOKEN),
        timeout=30,
    )
    assert response.status_code == 200, response.text
    job_id = response.json()["job_id"]

    def job_succeeded():
        status = requests.get(
            f"{dashboard_url}/api/jobs/{job_id}",
            headers=_bearer(FULL_ACCESS_TOKEN),
            timeout=10,
        ).json()["status"]
        assert status not in ("FAILED", "STOPPED"), status
        return status == "SUCCEEDED"

    wait_for_condition(job_succeeded, timeout=60)

    cli = subprocess.run(
        [
            "ray",
            "job",
            "submit",
            "--address",
            dashboard_url,
            "--",
            "echo",
            "additional-token-cli-job",
        ],
        env=_client_env(FULL_ACCESS_TOKEN),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert cli.returncode == 0, cli.stdout + cli.stderr
    assert "succeeded" in cli.stdout + cli.stderr


def _client_env(token: str) -> dict:
    """The environment of a client on another machine: only the given token."""
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("RAY_AUTH_TOKEN_PATH", "RAY_AUTH_ADDITIONAL_TOKENS_PATH")
    }
    env["RAY_AUTH_TOKEN"] = token
    return env


def _run_ray_client(client_address: str, token: str) -> subprocess.CompletedProcess:
    script = (
        "import ray\n"
        f"ray.init({client_address!r})\n"
        "print('RESULT', ray.get(ray.remote(lambda: 41 + 1).remote()))\n"
    )
    return subprocess.run(
        [sys.executable, "-c", script],
        env=_client_env(token),
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_ray_client_with_full_access_token_runs_tasks(cluster_with_additional_tokens):
    result = _run_ray_client(
        cluster_with_additional_tokens["client_address"], FULL_ACCESS_TOKEN
    )
    assert result.returncode == 0, result.stderr
    assert "RESULT 42" in result.stdout


def test_ray_client_with_metrics_token_fails_fast(cluster_with_additional_tokens):
    start = time.monotonic()
    result = _run_ray_client(
        cluster_with_additional_tokens["client_address"], METRICS_TOKEN
    )
    assert result.returncode != 0
    assert "AuthenticationError" in result.stderr, result.stderr
    assert time.monotonic() - start < 60
    assert METRICS_TOKEN not in result.stderr


if __name__ == "__main__":
    sys.exit(pytest.main(["-sv", __file__]))
