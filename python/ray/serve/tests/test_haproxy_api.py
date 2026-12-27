import asyncio
import collections
import hashlib
import json
import logging
import os
import signal
import socket
import socketserver
import stat
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from typing import Optional, Tuple
from unittest import mock

import httpx
import pytest
import pytest_asyncio
import requests
import uvicorn
import yaml
from fastapi import FastAPI, Request, Response
from starlette.responses import StreamingResponse

import ray
from ray import serve
from ray._common.network_utils import find_free_port, get_localhost_ip
from ray._common.test_utils import (
    async_wait_for_condition,
    fetch_prometheus_metrics,
    wait_for_condition,
)
from ray.serve._private import haproxy
from ray.serve._private.common import RequestProtocol
from ray.serve._private.constants import (
    PROXY_MIN_DRAINING_PERIOD_S,
    RAY_SERVE_ENABLE_HA_PROXY,
    RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_BUFSIZE,
    RAY_SERVE_HAPROXY_MAXCONN,
    RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD,
    SERVE_INGRESS_ROUTER_HEADER_PREFIX,
    SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER,
    SERVE_MULTIPLEXED_MODEL_ID,
    SERVE_SESSION_ID,
)
from ray.serve._private.haproxy import (
    BackendConfig,
    HAProxyApi,
    HAProxyConfig,
    HAProxyManager,
    ServerConfig,
    _routers_and_targets_by_backend,
)
from ray.serve._private.haproxy_metrics import HAProxyMetricsCollector
from ray.serve._private.routing_config import (
    RoutingConfigSnapshot,
    RoutingConfigVersion,
)
from ray.serve.config import HTTPOptions, gRPCOptions
from ray.serve.context import _get_global_client
from ray.serve.schema import ServeDeploySchema, Target, TargetGroup

logger = logging.getLogger(__name__)

# Skip all tests in this module if the HAProxy feature flag is not enabled
pytestmark = pytest.mark.skipif(
    not RAY_SERVE_ENABLE_HA_PROXY,
    reason="RAY_SERVE_ENABLE_HA_PROXY not set.",
)

EXCLUDED_ACL_NAMES = ("healthcheck", "routes")


def check_haproxy_ready(stats_port: int, timeout: int = 2) -> bool:
    """Check if HAProxy is ready by verifying the stats endpoint is accessible."""
    try:
        response = requests.get(f"http://127.0.0.1:{stats_port}/stats", timeout=timeout)
        return response.status_code == 200
    except Exception:
        return False


def _serve_fastapi_app(
    app: FastAPI,
    port: int,
    ready_check,
    timeout_keep_alive: int = 60,
):
    """Run `app` on uvicorn in a daemon thread; block until `ready_check()` is True."""
    config = uvicorn.Config(
        app=app,
        host="127.0.0.1",
        port=port,
        log_level="error",
        access_log=False,
        timeout_keep_alive=timeout_keep_alive,
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=lambda: asyncio.run(server.serve()), daemon=True)
    thread.start()
    wait_for_condition(ready_check)
    return server, thread


def _healthz_ready(port: int):
    return (
        lambda: requests.get(
            f"http://127.0.0.1:{port}/-/healthz", timeout=2
        ).status_code
        == 200
    )


def create_test_backend_server(port: int):
    """Create a test backend server with slow and fast endpoints using uvicorn."""
    app = FastAPI()

    @app.get("/-/healthz")
    async def health_endpoint():
        return {"status": "OK"}

    @app.get("/slow")
    async def slow_endpoint():
        await asyncio.sleep(3)  # 3-second delay
        return "Slow response completed"

    @app.get("/fast")
    async def fast_endpoint(req: Request, res: Response):
        res.headers["x-haproxy-reload-id"] = req.headers.get("x-haproxy-reload-id", "")

        return "Fast response"

    return _serve_fastapi_app(app, port, _healthz_ready(port))


def process_exists(pid: int) -> bool:
    """Check if a process with the given PID exists."""
    try:
        # Send signal 0 to check if process exists without actually sending a signal
        os.kill(pid, 0)
        return True
    except (OSError, ProcessLookupError):
        return False


def make_test_request(
    url: str,
    track_results: list = None,
    signal_started: threading.Event = None,
    timeout: int = 10,
):
    """Unified function to make test requests with optional result tracking."""
    try:
        if signal_started:
            signal_started.set()  # Signal that request has started

        start_time = time.time()
        response = requests.get(url, timeout=timeout)
        end_time = time.time()

        if track_results is not None:
            track_results.append(
                {
                    "status": response.status_code,
                    "duration": end_time - start_time,
                    "content": response.content,
                }
            )
    except Exception as ex:
        if track_results is not None:
            track_results.append({"error": str(ex)})


@pytest.fixture(autouse=True)
def clean_up_haproxy_processes():
    """Clean up haproxy processes before and after each test."""

    subprocess.run(
        ["pkill", "-x", "haproxy"], capture_output=True, text=True, check=False
    )
    yield
    # After test: verify no haproxy processes are running
    result = subprocess.run(
        ["pgrep", "-x", "haproxy"], capture_output=True, text=True, check=False
    )
    assert (
        result.returncode != 0 or not result.stdout.strip()
    ), f"HAProxy processes still running after test: {result.stdout.strip()}"


@pytest_asyncio.fixture
async def haproxy_api_cleanup():
    registered_apis = []

    def register(api: Optional[HAProxyApi]) -> None:
        if api is not None:
            registered_apis.append(api)

    yield register

    for api in registered_apis:
        proc = getattr(api, "_proc", None)
        if proc and proc.returncode is None:
            try:
                await api.stop()
            except Exception as exc:  # pragma: no cover - best effort cleanup
                logger.warning(f"Failed to stop HAProxy API cleanly: {exc}")
                try:
                    proc.kill()
                    await proc.wait()
                except Exception as kill_exc:
                    logger.error(
                        f"Failed to kill HAProxy process {proc.pid}: {kill_exc}"
                    )
        elif proc and proc.returncode is not None:
            continue


def test_generate_config_file_internal(haproxy_api_cleanup):
    """Test that initialize writes the correct config_stub file content using the actual template."""
    with tempfile.TemporaryDirectory() as temp_dir:
        # HAProxyApi resolves symlinks above its directory (/var on macOS).
        temp_dir = os.path.realpath(temp_dir)
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")
        default_dir = os.path.join(os.path.realpath("/tmp"), "haproxy-serve")

        config_stub = HAProxyConfig(
            socket_path=socket_path,
            maxconn=1000,
            nbthread=2,
            timeout_connect_s=5,
            timeout_client_s=30,
            timeout_server_s=30,
            timeout_http_request_s=10,
            timeout_queue_s=1,
            stats_port=8080,
            stats_uri="/mystats",
            health_check_fall=3,
            health_check_rise=2,
            health_check_inter="2s",
            http_health_check_path="/health",
            http_options=HTTPOptions(
                host="0.0.0.0",
                port=8000,
                keep_alive_timeout_s=55,
            ),
            has_received_routes=True,
            has_received_servers=True,
            enable_hap_optimization=True,
        )
        backend_config_stub = {
            "api_backend": BackendConfig(
                name="api_backend",
                path_prefix="/api",
                app_name="api_backend",
                timeout_http_keep_alive_s=60,
                timeout_tunnel_s=60,
                http_health_check_path="/api/health",
                health_check_fall=2,
                health_check_rise=3,
                health_check_inter="5s",
                servers=[
                    ServerConfig(name="api_server1", host="127.0.0.1", port=8001),
                    ServerConfig(name="api_server2", host="127.0.0.1", port=8002),
                ],
                fallback_server=ServerConfig(
                    name="api_fallback_server", host="127.0.0.1", port=8500
                ),
            ),
            "web_backend": BackendConfig(
                name="web_backend",
                path_prefix="/web",
                app_name="web_backend",
                timeout_connect_s=3,
                timeout_server_s=25,
                timeout_http_keep_alive_s=45,
                timeout_tunnel_s=45,
                servers=[
                    ServerConfig(name="web_server1", host="127.0.0.1", port=8003),
                ],
                # No health check overrides - should use global defaults
            ),
        }

        with mock.patch(
            "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
            config_file_path,
        ):

            api = HAProxyApi(
                cfg=config_stub,
                backend_configs=backend_config_stub,
                config_file_path=config_file_path,
            )

            api.cfg.balance_algorithm = "random(2)"

            try:
                api._generate_config_file_internal()

                # Read and verify the generated file
                with open(config_file_path, "r") as f:
                    actual_content = f.read()

                routes = '{\\"/api\\":\\"api_backend\\",\\"/web\\":\\"web_backend\\"}'
                # Expected configuration stub (matching the actual template output)
                expected_config = f"""
global
    # Access/event log at `info`. The system endpoints (/-/healthz, /-/routes)
    # tag their logs `debug` so they are dropped here but still reach the
    # rfc5424 metrics socket (level `debug`) when metrics are enabled -- mirroring
    # the proxy, which records their metric but not their access log.
    log 127.0.0.1:514 local0 info
    stats socket {socket_path} mode 600 level admin expose-fd listeners
    stats timeout 30s
    maxconn 1000
    nbthread 2
    tune.bufsize 16384
    server-state-base /tmp/haproxy-serve
    server-state-file {default_dir}/server-state
    hard-stop-after 120s
defaults
    mode http
    option log-health-checks
    timeout connect 5s
    timeout client 30s
    timeout server 30s
    timeout http-request 10s
    timeout http-keep-alive 55s
    timeout queue 1s
    log global
    option httplog
    option abortonclose
    option splice-request
    option splice-response
    # On a retry, use a different slot (`1`). retry-on defaults to connect
    # failures only (nothing was sent → safe to replay); override globally via
    # RAY_SERVE_HAPROXY_RETRY_ON. Inherited by every backend.
    option redispatch 1
    retry-on conn-failure
    # Set TCP_NODELAY on all connections
    option http-no-delay
    option idle-close-on-response
    # Normalize 502/503/504 to 500 per Serve's default behavior. 503
    # covers HAProxy's own "all retries exhausted / no server" response.
    errorfile 502 {temp_dir}/500.http
    errorfile 503 {temp_dir}/500.http
    errorfile 504 {temp_dir}/500.http
    load-server-state-from-file global
    balance random(2)
frontend prometheus
    bind :9101
    mode http
    http-request use-service prometheus-exporter if {{ path /metrics }}
    no log
frontend http_frontend
    bind *:8000
    log global
    # Per-request HTTP ingress metrics. One RFC 5424 line per request matched to
    # a Serve app backend, scraped into the serve_num_http_* /
    # serve_http_request_latency_ms families (the metrics the Python proxy emits
    # in non-HAProxy mode). Goes only to the rfc5424 target below; the inherited
    # rfc3164 targets do not include the SD section, so their byte stream is
    # unchanged. The general fields come from txn.serve_* vars set per backend
    # below; %ST/%Ta/%ts render unquoted (HAProxy does not quote those aliases).
    # term_state (%ts) is HAProxy's 2-char session termination state; a leading "C"
    # means the client aborted, which the collector maps to status 499 to match the
    # Python proxy's client-disconnect convention. When ingress-request-router
    # metrics are also enabled, the router-specific fields are appended to the same
    # line.
    log {default_dir}/metrics.sock len 8192 format rfc5424 local1 debug
    log-format-sd "%{{+Q,+E}}o [serve@1 app=%[var(txn.serve_app)] route=%[var(txn.serve_route)] method=%HM status=%ST latency_ms=%Ta deployment=%[var(txn.serve_deployment)] term_state=%ts]"
    # Health check endpoint
    acl healthcheck path -i /-/healthz
    # Keep health checks out of the access log but still record their metric:
    # tag them `debug` so the access-log target (level info) drops them while the
    # metrics socket (level debug) keeps them. Mirrors the proxy, which records
    # the healthz metric with should_record_access_log=False.
    http-request set-log-level debug if healthcheck
    http-request set-var-fmt(txn.serve_route) "/-/healthz" if healthcheck
    # 200 if any backend has at least one server UP
    acl backend_api_backend_server_up nbsrv(api_backend) ge 1
    acl backend_web_backend_server_up nbsrv(web_backend) ge 1
    # Any backend with a server UP passes the health check (OR logic)
    http-request return status 200 content-type text/plain string "success" if healthcheck backend_api_backend_server_up
    http-request return status 200 content-type text/plain string "success" if healthcheck backend_web_backend_server_up
    http-request return status 503 content-type text/plain string "Service Unavailable" if healthcheck
    # Routes endpoint
    acl routes path -i /-/routes
    # Like health checks: kept out of the access log (tagged `debug`); its metric
    # is recorded (route=/-/routes, app unset) when metrics are enabled.
    http-request set-log-level debug if routes
    http-request set-var-fmt(txn.serve_route) "/-/routes" if routes
    http-request return status 200 content-type application/json string "{routes}" if routes
    # Per-backend path ACLs (used for both ingress-request-router dispatch
    # and static use_backend selection below).
    acl is_api_backend path_beg /api/
    acl is_api_backend path /api
    acl is_web_backend path_beg /web/
    acl is_web_backend path /web
    # Per-request HTTP metric vars (app / route / ingress deployment), set on the
    # first matching backend. Backends are sorted longest-prefix-first and the
    # !found guard makes the longest match win, mirroring the use_backend rules
    # below. Requests that match no app backend (e.g. /-/routes, 404s) leave
    # these unset, so the collector can skip them.
    http-request set-var-fmt(txn.serve_app) "api_backend" if is_api_backend !{{ var(txn.serve_app) -m found }}
    http-request set-var-fmt(txn.serve_route) "/api" if is_api_backend !{{ var(txn.serve_route) -m found }}
    http-request set-var-fmt(txn.serve_app) "web_backend" if is_web_backend !{{ var(txn.serve_app) -m found }}
    http-request set-var-fmt(txn.serve_route) "/web" if is_web_backend !{{ var(txn.serve_route) -m found }}
    # Static routing based on path prefixes in decreasing length then alphabetical order
    use_backend api_backend if is_api_backend
    use_backend web_backend if is_web_backend
    default_backend default_backend
backend default_backend
    http-request return status 404 content-type text/plain lf-string "Path \'%[path]\' not found. Ping http://.../-/routes for available routes."
backend api_backend
    log global
    # Enable HTTP connection reuse for better performance
    http-reuse always
    # Set backend-specific timeouts, overriding defaults if specified
    # Set timeouts to support keep-alive connections
    timeout http-keep-alive 60s
    timeout tunnel 60s
    # Health check configuration - use backend-specific or global defaults
    # HTTP health check with custom path
    option httpchk GET /api/health
    http-check expect status 200
    default-server fastinter 250ms downinter 250ms fall 2 rise 3 inter 5s check
    # Servers in this backend
    server api_server1 127.0.0.1:8001 check observe layer4 error-limit 3 on-error mark-down
    server api_server2 127.0.0.1:8002 check observe layer4 error-limit 3 on-error mark-down
    # Fallback to head node's Serve proxy when no ingress replicas are available
    server api_fallback_server 127.0.0.1:8500 check backup
backend web_backend
    log global
    # Enable HTTP connection reuse for better performance
    http-reuse always
    # Set backend-specific timeouts, overriding defaults if specified
    timeout connect 3s
    timeout server 25s
    # Set timeouts to support keep-alive connections
    timeout http-keep-alive 45s
    timeout tunnel 45s
    # Health check configuration - use backend-specific or global defaults
    # HTTP health check with custom path
    option httpchk GET /-/healthz
    http-check expect status 200
    default-server fastinter 250ms downinter 250ms fall 3 rise 2 inter 2s check
    # Servers in this backend
    server web_server1 127.0.0.1:8003 check observe layer4 error-limit 3 on-error mark-down
listen stats
  bind *:8080
  stats enable
  stats uri /mystats
  stats refresh 1s
"""

                # Compare the entire configuration
                assert actual_content.strip() == expected_config.strip()
            finally:
                # Clean up any temporary files created by initialize()
                temp_files = ["haproxy.cfg", "routes.map"]
                for temp_file in temp_files:
                    try:
                        if os.path.exists(temp_file):
                            os.remove(temp_file)
                    except (FileNotFoundError, OSError):
                        pass  # File already removed or doesn't exist


def test_config_escapes_special_characters_in_names(haproxy_api_cleanup):
    """App / deployment names can contain most characters (see
    test_deploy_with_any_characters; '#' is rejected at deploy time). They must
    still be escaped when rendered into the metric set-var-fmt values so a '#'
    (HAProxy comment char) or other special character can't corrupt the config
    (regression for the set-var(...) str(...) injection)."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        config = HAProxyConfig(
            http_options=HTTPOptions(host="127.0.0.1", port=8000),
            stats_port=8404,
            socket_path=os.path.join(temp_dir, "admin.sock"),
            metrics_enabled=True,
            has_received_routes=True,
            has_received_servers=True,
        )
        backend_configs = {
            "http-test": BackendConfig(
                name="http-test",
                path_prefix="/test",
                app_name="app#name",
                ingress_deployment_name="dep#123",
                servers=[ServerConfig(name="s1", host="127.0.0.1", port=8001)],
            )
        }
        api = HAProxyApi(
            cfg=config,
            backend_configs=backend_configs,
            config_file_path=config_file_path,
        )
        api._generate_config_file_internal()
        with open(config_file_path, "r") as f:
            cfg = f.read()
        # Escaped set-var-fmt form (double-quoted), not the injection-prone
        # unquoted str(...) form that treats '#' as a comment.
        assert 'set-var-fmt(txn.serve_deployment) "dep#123"' in cfg
        assert 'set-var-fmt(txn.serve_app) "app#name"' in cfg
        assert "str(dep#123)" not in cfg
        assert "str(app#name)" not in cfg


def test_generate_config_close_spread_time(haproxy_api_cleanup):
    """`close-spread-time` is rendered in the global section when configured
    and omitted when unset (the default)."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        def generate_config(close_spread_time_s):
            config_stub = HAProxyConfig(
                socket_path=socket_path,
                close_spread_time_s=close_spread_time_s,
                http_options=HTTPOptions(host="0.0.0.0", port=8000),
                has_received_routes=True,
                has_received_servers=True,
            )
            with mock.patch(
                "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
                config_file_path,
            ):
                api = HAProxyApi(
                    cfg=config_stub,
                    backend_configs={},
                    config_file_path=config_file_path,
                )
                api._generate_config_file_internal()
            with open(config_file_path, "r") as f:
                return f.read()

        assert "close-spread-time 60s" in generate_config(60)
        assert "close-spread-time" not in generate_config(None)


_GRPC_SERVICER = (
    "ray.serve.generated.serve_pb2_grpc.add_UserDefinedServiceServicer_to_server"
)


def _grpc_frontend_section(cfg: str) -> str:
    """The `frontend grpc_frontend` block: its header up to the next section."""
    lines = cfg.split("frontend grpc_frontend\n", 1)[1].splitlines()
    end = next(
        (i for i, line in enumerate(lines) if line and not line[0].isspace()),
        len(lines),
    )
    return "\n".join(lines[:end])


@pytest.mark.parametrize("client_fin_ms", [100, 0])
def test_generate_config_grpc_timeout_client_fin(client_fin_ms):
    """`timeout client-fin` is rendered in the gRPC frontend only, and omitted at 0."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        config_stub = HAProxyConfig(
            socket_path=os.path.join(temp_dir, "admin.sock"),
            grpc_timeout_client_fin_ms=client_fin_ms,
            http_options=HTTPOptions(host="0.0.0.0", port=8000),
            grpc_options=gRPCOptions(
                port=9000, grpc_servicer_functions=[_GRPC_SERVICER]
            ),
            has_received_routes=True,
            has_received_servers=True,
        )
        with mock.patch(
            "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
            config_file_path,
        ):
            api = HAProxyApi(
                cfg=config_stub, backend_configs={}, config_file_path=config_file_path
            )
            api._generate_config_file_internal()
        with open(config_file_path, "r") as f:
            cfg = f.read()

    if client_fin_ms:
        assert f"timeout client-fin {client_fin_ms}ms" in _grpc_frontend_section(cfg)
        assert cfg.count("timeout client-fin") == 1
    else:
        assert "timeout client-fin" not in cfg


_H2_PREFACE = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n"
_H2_SETTINGS = 0x4
_H2_GOAWAY = 0x7
_H2_FLAG_ACK = 0x1


def _h2_empty_frame(frame_type: int, flags: int = 0) -> bytes:
    return bytes([0, 0, 0, frame_type, flags, 0, 0, 0, 0])


def _h2_frames(data: bytes) -> list:
    """(type, flags) of the complete HTTP/2 frames in data."""
    frames, i = [], 0
    while i + 9 <= len(data):
        length = int.from_bytes(data[i : i + 3], "big")
        frames.append((data[i + 3], data[i + 4]))
        i += 9 + length
    return frames


def _read_until_closed(sock: socket.socket, timeout_s: float) -> bytes:
    """Read until the peer closes, acking its SETTINGS like a real client
    (HAProxy keeps the connection open until then). Raises socket.timeout if
    it stays open."""
    sock.settimeout(timeout_s)
    data, acked = b"", False
    while chunk := sock.recv(65536):
        data += chunk
        if not acked and (_H2_SETTINGS, 0) in _h2_frames(data):
            sock.sendall(_h2_empty_frame(_H2_SETTINGS, _H2_FLAG_ACK))
            acked = True
    return data


@pytest.mark.asyncio
async def test_grpc_goaway_connection_closed_after_reload(haproxy_api_cleanup):
    """A gRPC connection the old worker accepted, but first reads while
    soft-stopping, gets GOAWAY and must then be closed. grpcio >= 1.83 never
    sends a pending call on such a connection, so left open it hangs."""
    with tempfile.TemporaryDirectory() as temp_dir:
        grpc_port = find_free_port()
        config = HAProxyConfig(
            http_options=HTTPOptions(host="127.0.0.1", port=find_free_port()),
            grpc_options=gRPCOptions(
                port=grpc_port, grpc_servicer_functions=[_GRPC_SERVICER]
            ),
            stats_port=find_free_port(),
            socket_path=os.path.join(temp_dir, "admin.sock"),
        )
        api = HAProxyApi(
            cfg=config,
            backend_configs={},
            config_file_path=os.path.join(temp_dir, "haproxy.cfg"),
        )
        haproxy_api_cleanup(api)
        await api.start()

        # Accepted by the current worker; it sees no bytes until it soft-stops.
        sock = socket.create_connection(("127.0.0.1", grpc_port))
        try:
            await asyncio.sleep(0.2)
            await api._graceful_reload()
            sock.sendall(_H2_PREFACE + _h2_empty_frame(_H2_SETTINGS))
            received = await asyncio.to_thread(_read_until_closed, sock, 5)
        finally:
            sock.close()

        assert _H2_GOAWAY in [frame_type for frame_type, _ in _h2_frames(received)]


def test_generate_backends_in_order(haproxy_api_cleanup):
    """Test that the backends are generated in the correct order."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        backend_config_stub = {
            "foo": BackendConfig(
                name="foo",
                path_prefix="/foo",
                app_name="foo",
            ),
            "foobar": BackendConfig(
                name="foobar",
                path_prefix="/foo/bar",
                app_name="foobar",
            ),
            "bar": BackendConfig(
                name="bar",
                path_prefix="/bar",
                app_name="bar",
            ),
            "default": BackendConfig(
                name="default",
                path_prefix="/",
                app_name="default",
            ),
        }

        with mock.patch(
            "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
            config_file_path,
        ):
            api = HAProxyApi(
                cfg=HAProxyConfig(),
                config_file_path=config_file_path,
                backend_configs=backend_config_stub,
            )

            api._generate_config_file_internal()

        # Read and verify the generated file
        lines = []
        with open(config_file_path, "r") as f:
            lines = f.readlines()

        acl_names = []
        path_begs = []
        paths = []
        backend_lines = []
        for line in lines:
            line = line.strip()
            if line.startswith("acl"):
                acl_name = line.split(" ")[1]
                if acl_name in EXCLUDED_ACL_NAMES:
                    continue

                acl_names.append(acl_name)

                # strip prefix/suffix added for acl checks
                backend_name = (
                    acl_name.lstrip("is_")
                    .replace("backend_", "")
                    .replace("_server_up", "")
                )
                assert backend_name in backend_config_stub

                condition = line.split(" ")[-2]
                if condition == "path_beg":
                    path_prefix = line.split(" ")[-1].rstrip("/") or "/"
                    assert backend_config_stub[backend_name].path_prefix == path_prefix
                    path_begs.append(path_prefix)
                elif condition == "path":
                    path_prefix = line.split(" ")[-1]
                    assert backend_config_stub[backend_name].path_prefix == path_prefix
                    paths.append(path_prefix)
                else:
                    # gt condition is used for health check, no need to check.
                    continue
            if line.startswith("use_backend"):
                acl_name = line.split(" ")[-1]
                assert acl_name in acl_names
                backend_lines.append(acl_name)

        expected_order = ["is_foobar", "is_bar", "is_foo", "is_default"]
        assert backend_lines == expected_order


def _make_api(temp_dir, backend_configs):
    config_file_path = os.path.join(temp_dir, "haproxy.cfg")
    return HAProxyApi(
        cfg=HAProxyConfig(socket_path=os.path.join(temp_dir, "admin.sock")),
        config_file_path=config_file_path,
        backend_configs=backend_configs,
    )


def test_routers_and_targets_prefers_colocated_router():
    """Each HAProxy round-robins across the routers co-located on its own node,
    and falls back to a single deterministic pick when none is co-located."""
    local = "10.0.0.1"

    colocated = [
        BackendConfig(
            name="llm",
            path_prefix="/",
            servers=[
                ServerConfig(name="r1", host=local, port=30001, replica_id="rid_1")
            ],
            ingress_request_router_servers=[
                ServerConfig(name="router_local_b", host=local, port=9001),
                ServerConfig(name="router_local_a", host=local, port=9000),
                ServerConfig(name="router_remote", host="10.0.0.2", port=9000),
            ],
        )
    ]
    # Both on-node routers form the sorted pool; the remote router is excluded.
    routers, _ = _routers_and_targets_by_backend(colocated, local_host=local)
    assert [s.name for s in routers["llm"]] == ["router_local_a", "router_local_b"]

    # No router on this node falls back to a single lexicographically smallest.
    remote_only = [
        BackendConfig(
            name="llm",
            path_prefix="/",
            servers=[
                ServerConfig(name="r1", host="10.0.0.5", port=30001, replica_id="rid_1")
            ],
            ingress_request_router_servers=[
                ServerConfig(name="router_a", host="10.0.0.2", port=9000),
                ServerConfig(name="router_b", host="10.0.0.3", port=9000),
            ],
        )
    ]
    routers, _ = _routers_and_targets_by_backend(remote_only, local_host=local)
    assert [s.name for s in routers["llm"]] == ["router_a"]


def test_write_ingress_request_router_lua_pools_colocated_routers(haproxy_api_cleanup):
    """Multiple co-located routers render as a pool in the app's ROUTERS entry."""
    local = get_localhost_ip()
    with tempfile.TemporaryDirectory() as temp_dir:
        backend = BackendConfig(
            name="llm",
            path_prefix="/",
            app_name="llm",
            servers=[
                ServerConfig(name="r1", host=local, port=30001, replica_id="rid_1"),
            ],
            ingress_request_router_servers=[
                ServerConfig(name="router_a", host=local, port=9000),
                ServerConfig(name="router_b", host=local, port=9001),
            ],
        )
        api = _make_api(temp_dir, {"llm": backend})

        result = api._write_ingress_request_router_lua([backend])
        assert result is not None
        with open(result) as f:
            lua = f.read()

        # Both co-located routers land in the pool the Lua round-robins over.
        assert "port = 9000" in lua and "port = 9001" in lua


def test_write_ingress_request_router_lua_no_routers(haproxy_api_cleanup):
    """No backend has ingress_request_router_servers -> returns None and writes no Lua file."""
    with tempfile.TemporaryDirectory() as temp_dir:
        backend = BackendConfig(
            name="plain",
            path_prefix="/",
            app_name="plain",
            servers=[
                ServerConfig(
                    name="s1", host="10.0.0.1", port=8001, replica_id="replica_1"
                ),
            ],
        )
        api = _make_api(temp_dir, {"plain": backend})

        result = api._write_ingress_request_router_lua([backend])

        assert result is None
        assert not os.path.exists(os.path.join(temp_dir, "ingress_request_router.lua"))


def test_router_servers_without_replica_ids_emits_no_lua_directives(
    haproxy_api_cleanup,
):
    """Backend with router servers but no replica IDs must emit neither the
    global `lua-load-per-thread` nor the frontend `lua.route_*` action."""
    with tempfile.TemporaryDirectory() as temp_dir:
        api = _make_api(
            temp_dir,
            {
                "llm": BackendConfig(
                    name="llm",
                    path_prefix="/",
                    app_name="llm",
                    # Router is configured, but no replica has a replica_id.
                    servers=[
                        ServerConfig(
                            name="r1", host="10.0.0.1", port=30001, replica_id=None
                        )
                    ],
                    ingress_request_router_servers=[
                        ServerConfig(name="router", host="10.0.0.10", port=9000)
                    ],
                ),
            },
        )
        with mock.patch(
            "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
            api.config_file_path,
        ):
            api._generate_config_file_internal()
        with open(api.config_file_path) as f:
            cfg = f.read()

        assert "lua.route_via_ingress_request_router" not in cfg
        assert not os.path.exists(os.path.join(temp_dir, "ingress_request_router.lua"))


def test_ingress_request_router_does_not_leak_into_other_backends(
    haproxy_api_cleanup,
):
    """Pin the Jinja guard: a backend without ingress_request_router_servers gets no
    via-ingress-request-router companion and doesn't contribute to
    is_via_ingress_request_router. The end-to-end test only exercises a
    single router-routed backend, so this regression isn't caught there."""
    with tempfile.TemporaryDirectory() as temp_dir:
        api = _make_api(
            temp_dir,
            {
                "llm": BackendConfig(
                    name="llm",
                    path_prefix="/",
                    app_name="llm",
                    servers=[
                        ServerConfig(
                            name="r1",
                            host="10.0.0.1",
                            port=30001,
                            replica_id="rid_1",
                        )
                    ],
                    ingress_request_router_servers=[
                        ServerConfig(name="router", host="10.0.0.10", port=9000)
                    ],
                ),
                "api": BackendConfig(
                    name="api",
                    path_prefix="/api",
                    app_name="api",
                    servers=[ServerConfig(name="api1", host="10.0.0.20", port=8001)],
                ),
            },
        )
        with mock.patch(
            "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
            api.config_file_path,
        ):
            api._generate_config_file_internal()
        with open(api.config_file_path) as f:
            cfg = f.read()

        assert "backend llm-via-ingress-request-router" in cfg
        assert "backend api-via-ingress-request-router" not in cfg
        assert "option http-buffer-request" not in cfg
        direct_backend = cfg.split("backend llm-via-ingress-request-router", 1)[1]
        direct_backend = direct_backend.split("listen stats", 1)[0]
        assert "http-reuse always" in direct_backend
        assert "option http-server-close" not in direct_backend
        # Only router-bearing backends contribute a set-var directive that
        # arms the Lua dispatch; the plain `api` backend must not.
        assert "set-var(txn.ingress_request_router_app) str(llm)" in cfg
        assert "set-var(txn.ingress_request_router_app) str(api)" not in cfg


def test_router_failure_503_rule_appears_before_use_backend(haproxy_api_cleanup):
    """The 503-on-router-failure rule must be rendered before any
    ``use_backend`` directive. If it isn't, a failed Lua dispatch would
    silently fall through to the primary backend and the router policy
    the operator opted into would be invisibly bypassed."""
    with tempfile.TemporaryDirectory() as temp_dir:
        api = _make_api(
            temp_dir,
            {
                "llm": BackendConfig(
                    name="llm",
                    path_prefix="/",
                    app_name="llm",
                    servers=[
                        ServerConfig(
                            name="r1",
                            host="10.0.0.1",
                            port=30001,
                            replica_id="rid_1",
                        )
                    ],
                    ingress_request_router_servers=[
                        ServerConfig(name="router", host="10.0.0.10", port=9000)
                    ],
                ),
            },
        )
        with mock.patch(
            "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
            api.config_file_path,
        ):
            api._generate_config_file_internal()
        with open(api.config_file_path) as f:
            cfg = f.read()

        # Parse line-by-line so we don't accidentally match the substring
        # "use_backend" inside an explanatory comment block rendered above.
        lines = cfg.splitlines()
        sentinel_line = next(
            (
                i
                for i, ln in enumerate(lines)
                if "var(txn.ingress_request_router_failed) -m found" in ln
            ),
            None,
        )
        first_use_backend_line = next(
            (i for i, ln in enumerate(lines) if ln.strip().startswith("use_backend ")),
            None,
        )
        assert sentinel_line is not None, cfg
        assert first_use_backend_line is not None, cfg
        assert sentinel_line < first_use_backend_line, (
            "503-on-router-failure rule must precede every use_backend so a "
            "failed dispatch does not silently fall through to the primary "
            "backend.\n" + cfg
        )
        # Spot-check rule shape.
        assert "status 503" in cfg, cfg
        assert "X-Serve-Reason" in cfg, cfg


def test_ingress_backend_inherits_global_retry_policy(haproxy_api_cleanup):
    """The ``-via-ingress-request-router`` backend defines no retry directives
    of its own — it inherits retry-on / retries / redispatch from the defaults
    block (one policy everywhere). Only timeout server remains a per-ingress
    override."""
    backends = {
        "llm": BackendConfig(
            name="llm",
            path_prefix="/",
            app_name="llm",
            servers=[
                ServerConfig(name="r1", host="10.0.0.1", port=30001, replica_id="rid_1")
            ],
            ingress_request_router_servers=[
                ServerConfig(name="router", host="10.0.0.10", port=9000)
            ],
        ),
    }

    def render(cfg_overrides):
        with tempfile.TemporaryDirectory() as temp_dir:
            api = HAProxyApi(
                cfg=HAProxyConfig(
                    socket_path=os.path.join(temp_dir, "admin.sock"),
                    **cfg_overrides,
                ),
                config_file_path=os.path.join(temp_dir, "haproxy.cfg"),
                backend_configs=backends,
            )
            with mock.patch(
                "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
                api.config_file_path,
            ):
                api._generate_config_file_internal()
            with open(api.config_file_path) as f:
                return f.read()

    # retry-on is defined once (defaults block); the ingress backend inherits it.
    unset = render({})
    assert "ingress-request-router" in unset  # backend still rendered
    assert unset.count("\n    retry-on ") == 1
    assert "\n    retries " not in unset

    # With the global retry knobs and the ingress timeout override all set, the
    # retry knobs render once (defaults block) and are inherited by the ingress
    # backend; only timeout server renders there as a per-ingress override.
    set_cfg = render(
        {
            "retry_on": "conn-failure junk-response",
            "retries": 4,
            "ingress_timeout_server_s": 5,
        }
    )
    assert set_cfg.count("\n    retry-on conn-failure junk-response\n") == 1
    assert set_cfg.count("\n    retries 4\n") == 1
    assert "\n    timeout server 5s\n" in set_cfg


def test_global_retry_knobs_render(haproxy_api_cleanup):
    """RAY_SERVE_HAPROXY_RETRY_ON / RETRIES drive the defaults block (inherited
    by every backend). Defaults to `conn-failure` with no explicit `retries`."""

    def render(overrides):
        with tempfile.TemporaryDirectory() as temp_dir:
            api = HAProxyApi(
                cfg=HAProxyConfig(
                    socket_path=os.path.join(temp_dir, "admin.sock"), **overrides
                ),
                config_file_path=os.path.join(temp_dir, "haproxy.cfg"),
            )
            with mock.patch(
                "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
                api.config_file_path,
            ):
                api._generate_config_file_internal()
            with open(api.config_file_path) as f:
                return f.read()

    # Default: conn-failure only, no explicit retries line.
    default_cfg = render({})
    assert "\n    retry-on conn-failure\n" in default_cfg
    assert "\n    retries " not in default_cfg

    # Both knobs override the defaults block.
    overridden = render({"retry_on": "conn-failure junk-response", "retries": 2})
    assert "\n    retry-on conn-failure junk-response\n" in overridden
    assert "\n    retries 2\n" in overridden


# Overriding any of these is supported, and makes the shipped-default
# assertions below meaningless rather than false, so the test opts out instead.
_DEFAULT_TUNING_ENV_VARS = (
    "RAY_SERVE_HAPROXY_OBSERVE_MARK_DOWN_ENABLED",
    "RAY_SERVE_HAPROXY_OBSERVE_ERROR_LIMIT",
    "RAY_SERVE_HAPROXY_TIMEOUT_CONNECT_S",
    "RAY_SERVE_HAPROXY_TIMEOUT_SERVER_S",
)


@pytest.mark.skipif(
    any(v in os.environ for v in _DEFAULT_TUNING_ENV_VARS),
    reason=f"environment overrides one of {_DEFAULT_TUNING_ENV_VARS}",
)
def test_default_data_plane_tuning_renders(haproxy_api_cleanup):
    """The shipped defaults bound connect time, mark dead replicas down from
    live traffic, and leave `timeout server` unset.

    Every other test in this file passes explicit overrides, so nothing else
    would catch a silent change to these; each one changes how every Serve
    cluster routes."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        api = HAProxyApi(
            cfg=HAProxyConfig(socket_path=os.path.join(temp_dir, "admin.sock")),
            backend_configs={
                "api": BackendConfig(
                    name="api",
                    path_prefix="/api",
                    app_name="api",
                    servers=[
                        ServerConfig(
                            name="s1", host="127.0.0.1", port=8001, replica_id="rid_1"
                        )
                    ],
                )
            },
            config_file_path=config_file_path,
        )
        api._generate_config_file_internal()
        with open(config_file_path) as f:
            cfg = f.read()

    # Replicas are in-cluster: a connect that takes seconds means the node is
    # gone, and failing fast lets redispatch reach another replica in time.
    assert "\n    timeout connect 5s\n" in cfg

    # No `timeout server`. It is a server-side inactivity limit applied to every
    # connection on the live process, so any value caps request duration -- and
    # Serve's own request_timeout_s defaults to no timeout. hard-stop-after
    # bounds draining workers on a separate clock.
    assert "\n    timeout server " not in cfg

    # Live traffic marks a dead replica DOWN without waiting for a health check.
    assert (
        "server s1 127.0.0.1:8001 check observe layer4 "
        "error-limit 3 on-error mark-down"
    ) in cfg


@pytest.mark.parametrize("forward_body", [True, False])
def test_ingress_request_router_forward_body_gate_renders(
    haproxy_api_cleanup, monkeypatch, forward_body
):
    """The FORWARD_BODY escape hatch must drive both:
    - HAProxy ``wait-for-body`` + ``tune.bufsize`` directives (memory cost
      and the per-request body round-trip), and
    - the Lua ``FORWARD_BODY`` constant (whether the action reads the body
      and forwards it to ``/internal/route``).

    Off by default: round-robin ignores the body, so neither cost is paid.
    """
    monkeypatch.setattr(
        "ray.serve._private.haproxy.RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY",
        forward_body,
    )
    with tempfile.TemporaryDirectory() as temp_dir:
        api = _make_api(
            temp_dir,
            {
                "llm": BackendConfig(
                    name="llm",
                    path_prefix="/",
                    app_name="llm",
                    servers=[
                        ServerConfig(
                            name="r1",
                            host="10.0.0.1",
                            port=30001,
                            replica_id="rid_1",
                        )
                    ],
                    ingress_request_router_servers=[
                        ServerConfig(name="router", host="10.0.0.10", port=9000)
                    ],
                ),
            },
        )
        with mock.patch(
            "ray.serve._private.constants.RAY_SERVE_HAPROXY_CONFIG_FILE_LOC",
            api.config_file_path,
        ):
            api._generate_config_file_internal()
        with open(api.config_file_path) as f:
            cfg = f.read()
        with open(os.path.join(temp_dir, "ingress_request_router.lua")) as f:
            lua = f.read()

        if forward_body:
            assert "wait-for-body" in cfg, cfg
            assert (
                f"tune.bufsize {RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_BUFSIZE}"
                in cfg
            ), cfg
            assert "local FORWARD_BODY = true" in lua, lua
        else:
            assert "wait-for-body" not in cfg, cfg
            assert "local FORWARD_BODY = false" in lua, lua
        assert f"maxconn {RAY_SERVE_HAPROXY_MAXCONN}" in cfg, cfg
        assert (
            "http-request del-header x-serve-router- -m beg "
            "if has_ingress_request_router_app"
        ) in cfg
        assert (
            "http-request del-header serve_multiplexed_model_id "
            "if has_ingress_request_router_app"
        ) in cfg
        assert (
            "http-request del-header serve-multiplexed-model-id "
            "if has_ingress_request_router_app"
        ) in cfg
        assert "x-serve-router-original-method" not in lua
        assert "extract_json_string" not in lua


def _create_replica_server(port: int, replica_id_header: str):
    """Fake data-plane replica that echoes routing and request-ID headers."""
    app = FastAPI()

    @app.get("/-/healthz")
    async def health():
        return {"status": "OK"}

    @app.api_route("/{path:path}", methods=["GET", "POST"])
    async def root(path: str, req: Request, res: Response):
        res.headers["x-replica-id"] = replica_id_header
        for name, value in req.headers.items():
            if name.startswith(SERVE_INGRESS_ROUTER_HEADER_PREFIX):
                res.headers[f"echo-{name}"] = value
            if name.replace("-", "_") == SERVE_MULTIPLEXED_MODEL_ID.replace("-", "_"):
                res.headers[f"echo-{name}"] = value
        res.headers["x-received-request-id"] = req.headers.get("x-request-id", "")
        body = await req.body()
        return {
            "replica": replica_id_header,
            "body_length": len(body),
            "body_sha256": hashlib.sha256(body).hexdigest(),
        }

    return _serve_fastapi_app(app, port, _healthz_ready(port))


def _create_router_server(
    port: int,
    replica_id_to_return: str,
    extra_response: Optional[dict] = None,
    health: Optional[dict] = None,
):
    """Fake /internal/route. Captures request data forwarded by HAProxy.

    /-/healthz returns 503 while ``health["healthy"]`` is False, as a draining
    replica does.
    """
    app = FastAPI()

    @app.get("/-/healthz")
    async def healthz():
        if health is not None and not health["healthy"]:
            return Response("DRAINING", status_code=503)
        return Response("success")

    captured = {
        "bodies": [],
        "headers": [],
        "request_ids": [],
        "request_paths": [],
        "model_ids": [],
    }

    @app.post("/internal/route")
    async def route(req: Request):
        body = await req.body()
        captured["bodies"].append(body.decode("utf-8"))
        captured["headers"].append(dict(req.headers))
        captured["request_ids"].append(req.headers.get("x-request-id", ""))
        captured["request_paths"].append(
            req.headers.get(SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER)
        )
        captured["model_ids"].append(req.headers.get(SERVE_MULTIPLEXED_MODEL_ID, ""))
        response = {"replica_id": replica_id_to_return}
        if extra_response:
            response.update(extra_response)
        return response

    def ready():
        return (
            requests.post(
                f"http://127.0.0.1:{port}/internal/route", json={}, timeout=2
            ).status_code
            == 200
        )

    server, thread = _serve_fastapi_app(app, port, ready)
    # Discard the readiness-probe data so callers see only client traffic.
    captured["bodies"].clear()
    captured["headers"].clear()
    captured["request_ids"].clear()
    captured["request_paths"].clear()
    captured["model_ids"].clear()
    return server, thread, captured


async def _start_router_haproxy(
    temp_dir,
    haproxy_port,
    stats_port,
    backend_configs,
    haproxy_api_cleanup,
    **config_overrides,
):
    """Build, start, and await readiness of an HAProxyApi for the ingress
    request router e2e tests. These tests share this scaffold and differ only
    in their backends, router behavior, and assertions."""
    config = HAProxyConfig(
        http_options=HTTPOptions(
            host="127.0.0.1",
            port=haproxy_port,
            keep_alive_timeout_s=58,
        ),
        stats_port=stats_port,
        socket_path=os.path.join(temp_dir, "admin.sock"),
        server_state_base=temp_dir,
        server_state_file=os.path.join(temp_dir, "server-state"),
        has_received_routes=True,
        has_received_servers=True,
        http_health_check_path="/-/healthz",
        health_check_inter="500ms",
        health_check_rise=1,
        health_check_fall=2,
        **config_overrides,
    )
    api = HAProxyApi(
        cfg=config,
        backend_configs=backend_configs,
        config_file_path=os.path.join(temp_dir, "haproxy.cfg"),
    )
    haproxy_api_cleanup(api)
    await api.start()
    wait_for_condition(lambda: check_haproxy_ready(stats_port), timeout=10)
    # Wait for primary-backend health checks to mark the replicas UP.
    await async_wait_for_condition(
        lambda: requests.get(
            f"http://127.0.0.1:{haproxy_port}/-/healthz", timeout=2
        ).status_code
        == 200,
        timeout=10,
    )
    return api


def _shutdown_fake_servers(servers, threads):
    """Signal uvicorn fake servers to exit and join their threads. Mirrors the
    teardown each router test runs in its finally block."""
    for srv in servers:
        try:
            srv.should_exit = True
        except Exception:
            pass
    for thr in threads:
        try:
            thr.join(timeout=5)
        except Exception:
            pass


@pytest.mark.asyncio
async def test_ingress_request_router_end_to_end(haproxy_api_cleanup, monkeypatch):
    """Run HAProxy against a fake router and verify all methods are pinned."""
    monkeypatch.setattr(
        "ray.serve._private.haproxy.RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY",
        True,
    )
    with tempfile.TemporaryDirectory() as temp_dir:
        haproxy_port = find_free_port()
        stats_port = find_free_port()
        replica_a_port = find_free_port()
        replica_b_port = find_free_port()
        router_port = find_free_port()

        actor_name_a = "SERVE_REPLICA::app#dep#aaa"
        actor_name_b = "SERVE_REPLICA::app#dep#bbb"

        replica_a, replica_a_thread = _create_replica_server(
            replica_a_port, replica_id_header="A"
        )
        replica_b, replica_b_thread = _create_replica_server(
            replica_b_port, replica_id_header="B"
        )
        router, router_thread, router_captured = _create_router_server(
            router_port,
            replica_id_to_return=actor_name_b,  # always pick B
            extra_response={
                "request_headers": {SERVE_MULTIPLEXED_MODEL_ID: "trusted-model"}
            },
        )

        try:
            backend = BackendConfig(
                name="llm",
                path_prefix="/",
                app_name="llm",
                http_health_check_path="/-/healthz",
                servers=[
                    ServerConfig(
                        name="A",
                        host="127.0.0.1",
                        port=replica_a_port,
                        replica_id=actor_name_a,
                    ),
                    ServerConfig(
                        name="B",
                        host="127.0.0.1",
                        port=replica_b_port,
                        replica_id=actor_name_b,
                    ),
                ],
                ingress_request_router_servers=[
                    ServerConfig(name="router", host="127.0.0.1", port=router_port),
                ],
            )

            await _start_router_haproxy(
                temp_dir,
                haproxy_port,
                stats_port,
                {"llm": backend},
                haproxy_api_cleanup,
            )

            # POST goes through the router. Router returns B's actor name,
            # so the request must land on replica B regardless of LB ordering.
            payload = {"prompt": "hello"}
            resp = requests.post(
                f"http://127.0.0.1:{haproxy_port}/v1/messages?trace=1",
                json=payload,
                headers={
                    SERVE_INGRESS_ROUTER_REQUEST_PATH_HEADER: "/v1/chat/completions"
                },
                timeout=5,
            )
            assert resp.status_code == 200, resp.text
            assert resp.headers.get("x-replica-id") == "B"
            assert router_captured["request_ids"] == [
                resp.headers.get("x-received-request-id")
            ]
            assert router_captured["request_ids"][0]
            # The actual path, without the query, identifies the API even if
            # the client supplies a conflicting router-owned header.
            assert router_captured["request_paths"] == ["/v1/messages"]

            # Direct streaming keeps a bounded request-body path for
            # prefix-cache-aware routing.
            assert router_captured["bodies"] == ['{"prompt": "hello"}']

            # Repeat to confirm the pin holds across requests.
            for _ in range(3):
                resp = requests.post(
                    f"http://127.0.0.1:{haproxy_port}/predict",
                    json=payload,
                    timeout=5,
                )
                assert resp.headers.get("x-replica-id") == "B"
            assert router_captured["bodies"] == ['{"prompt": "hello"}'] * 4
            assert len(router_captured["request_ids"]) == 4
            assert all(router_captured["request_ids"])

            # A leading-space word is typically one token with common BPE
            # tokenizers. Verify that a request approximating a million-token
            # prompt reaches both the  router and selected replica intact.
            large_body = json.dumps({"prompt": " token" * 1_000_000})
            large_body_size = len(large_body.encode())
            assert 262144 < large_body_size < 8 * 1024 * 1024
            resp = requests.post(
                f"http://127.0.0.1:{haproxy_port}/predict",
                data=large_body,
                headers={"content-type": "application/json"},
                timeout=30,
            )
            assert resp.status_code == 200, resp.text
            assert resp.headers.get("x-replica-id") == "B"
            assert resp.json()["body_length"] == large_body_size
            assert router_captured["bodies"][-1] == large_body

            n_router_calls_before_get = len(router_captured["bodies"])
            resp = requests.get(
                f"http://127.0.0.1:{haproxy_port}/health-passthrough",
                headers={
                    "x-routing-tenant": "tenant-a",
                    "connection": "x-hop-secret, close",
                    "x-hop-secret": "must-not-forward",
                },
                timeout=5,
            )
            assert resp.status_code == 200, resp.text
            assert resp.headers.get("x-replica-id") == "B"
            assert len(router_captured["bodies"]) == n_router_calls_before_get + 1
            assert router_captured["headers"][-1]["x-routing-tenant"] == "tenant-a"
            assert router_captured["headers"][-1]["host"] == (
                f"127.0.0.1:{router_port}"
            )
            assert router_captured["headers"][-1]["connection"] == "close"
            assert "x-hop-secret" not in router_captured["headers"][-1]

            # A model-multiplexed GET does use the router. HAProxy forwards the
            # client value to the internal router, strips it from the original
            # request, then installs the trusted value returned by the router.
            resp = requests.get(
                f"http://127.0.0.1:{haproxy_port}/model",
                headers={SERVE_MULTIPLEXED_MODEL_ID: "client-model"},
                timeout=5,
            )
            assert resp.status_code == 200, resp.text
            assert resp.headers.get("x-replica-id") == "B"
            assert router_captured["model_ids"][-1] == "client-model"
            assert (
                resp.headers.get(f"echo-{SERVE_MULTIPLEXED_MODEL_ID}")
                == "trusted-model"
            )

        finally:
            _shutdown_fake_servers(
                (replica_a, replica_b, router),
                (replica_a_thread, replica_b_thread, router_thread),
            )


@pytest_asyncio.fixture
async def ingress_router_pool(haproxy_api_cleanup, monkeypatch, tmp_path):
    """Serve three fake routers and expose the selected router in HTTP responses."""
    monkeypatch.setattr(haproxy, "RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY", True)
    monkeypatch.setattr(haproxy, "get_localhost_ip", lambda: "127.0.0.1")
    replica_port = find_free_port()
    router_ports = [find_free_port() for _ in range(3)]
    actor_name = "SERVE_REPLICA::app#dep#aaa"
    router_header = SERVE_INGRESS_ROUTER_HEADER_PREFIX + "test-router"
    replica, replica_thread = _create_replica_server(
        replica_port, replica_id_header="A"
    )
    routers = []
    router_health = [{"healthy": True} for _ in router_ports]

    def create_router(index):
        return _create_router_server(
            router_ports[index],
            replica_id_to_return=actor_name,
            extra_response={
                RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD: {
                    router_header: str(index)
                }
            },
            health=router_health[index],
        )

    async def start_proxy(name, reverse=False, nbthread=1):
        directory = tmp_path / name
        directory.mkdir(mode=0o700)
        port = find_free_port()
        backend = BackendConfig(
            name="llm",
            path_prefix="/",
            app_name="llm",
            http_health_check_path="/-/healthz",
            servers=[
                ServerConfig(
                    name="A", host="127.0.0.1", port=replica_port, replica_id=actor_name
                )
            ],
            ingress_request_router_servers=[
                ServerConfig(name=f"router_{i}", host="127.0.0.1", port=router_port)
                for i, router_port in enumerate(router_ports)
            ],
        )
        if reverse:
            backend.ingress_request_router_servers.reverse()
        api = await _start_router_haproxy(
            str(directory),
            port,
            find_free_port(),
            {"llm": backend},
            haproxy_api_cleanup,
            nbthread=nbthread,
            enable_hap_optimization=True,
            metrics_port=find_free_port(),
        )
        return api, backend, port

    def post(port, headers=None):
        response = requests.post(
            f"http://127.0.0.1:{port}/predict",
            json={"prompt": "hi"},
            headers=headers,
            timeout=5,
        )
        assert response.status_code == 200, response.text
        assert response.headers["x-replica-id"] == "A"
        return int(response.headers[f"echo-{router_header}"])

    def stop_router(index):
        server, thread, _ = routers[index]
        _shutdown_fake_servers((server,), (thread,))

    def restart_router(index):
        routers[index] = create_router(index)

    def set_router_healthy(index, healthy):
        router_health[index]["healthy"] = healthy

    try:
        for i in range(3):
            routers.append(create_router(i))
        yield SimpleNamespace(
            start_proxy=start_proxy,
            post=post,
            stop_router=stop_router,
            restart_router=restart_router,
            set_router_healthy=set_router_healthy,
        )
    finally:
        _shutdown_fake_servers(
            [replica] + [server for server, _, _ in routers],
            [replica_thread] + [thread for _, thread, _ in routers],
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("force_id_collision", [False, True])
async def test_router_session_affinity(
    ingress_router_pool, monkeypatch, force_id_collision
):
    """Session owners agree across proxies regardless of server ordering."""
    if force_id_collision:
        # Exercise ID collision resolution and wraparound through real routing.
        monkeypatch.setattr(haproxy, "crc32", lambda _: (1 << 20) - 1)
    pool = ingress_router_pool
    _, _, first_port = await pool.start_proxy("first", nbthread=1)
    # Session routing must not depend on Lua's per-thread round-robin cursors.
    _, _, second_port = await pool.start_proxy("second", reverse=True, nbthread=2)
    owners = {
        f"session-{i}": pool.post(first_port, {SERVE_SESSION_ID: f"session-{i}"})
        for i in range(32)
    }
    assert set(owners.values()) == {0, 1, 2}
    for sid, owner in owners.items():
        assert pool.post(first_port, {SERVE_SESSION_ID: sid}) == owner
        assert pool.post(second_port, {SERVE_SESSION_ID: sid}) == owner


@pytest.mark.asyncio
async def test_router_session_reload(ingress_router_pool):
    """Pool updates preserve unaffected sessions and restore owners on readdition."""
    pool = ingress_router_pool
    api, backend, port = await pool.start_proxy("proxy")
    owners = {
        f"session-{i}": pool.post(port, {SERVE_SESSION_ID: f"session-{i}"})
        for i in range(32)
    }
    original_servers = backend.ingress_request_router_servers
    removed = 1
    backend.ingress_request_router_servers = [
        s for s in original_servers if s.name != f"router_{removed}"
    ]
    api.set_backend_configs({"llm": backend})
    await api.reload()
    for sid, owner in owners.items():
        replacement = pool.post(port, {SERVE_SESSION_ID: sid})
        assert replacement != removed
        if owner != removed:
            assert replacement == owner
    backend.ingress_request_router_servers = original_servers
    api.set_backend_configs({"llm": backend})
    await api.reload()
    for sid, owner in owners.items():
        assert pool.post(port, {SERVE_SESSION_ID: sid}) == owner


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["stopped", "draining"])
async def test_router_session_failover(ingress_router_pool, failure):
    """A stopped or draining router loses its sessions; recovery restores them.

    A draining router still accepts connections, so only /-/healthz removes it.
    """
    pool = ingress_router_pool
    _, _, port = await pool.start_proxy("proxy")
    owners = {
        f"session-{i}": pool.post(port, {SERVE_SESSION_ID: f"session-{i}"})
        for i in range(32)
    }
    sid = next(iter(owners))
    failed_owner = owners[sid]
    if failure == "stopped":
        pool.stop_router(failed_owner)
    else:
        pool.set_router_healthy(failed_owner, False)
    await async_wait_for_condition(
        lambda: pool.post(port, {SERVE_SESSION_ID: sid}) != failed_owner, timeout=10
    )
    for session, owner in owners.items():
        if owner != failed_owner:
            assert pool.post(port, {SERVE_SESSION_ID: session}) == owner
    if failure == "stopped":
        pool.restart_router(failed_owner)
    else:
        pool.set_router_healthy(failed_owner, True)
    await async_wait_for_condition(
        lambda: pool.post(port, {SERVE_SESSION_ID: sid}) == failed_owner, timeout=10
    )
    for session, owner in owners.items():
        assert pool.post(port, {SERVE_SESSION_ID: session}) == owner


@pytest.mark.asyncio
async def test_router_session_headers(ingress_router_pool):
    """Client session headers control affinity; missing or empty values use round robin."""
    pool = ingress_router_pool
    _, _, port = await pool.start_proxy("proxy")
    sid = "session-0"
    owner = pool.post(port, {SERVE_SESSION_ID: sid})
    mixed_header = SERVE_SESSION_ID.upper().replace("-", "_", 1)
    assert pool.post(port, {mixed_header: sid}) == owner
    spoofed_sid = next(
        f"session-{i}"
        for i in range(1, 32)
        if pool.post(port, {SERVE_SESSION_ID: f"session-{i}"}) != owner
    )
    assert (
        pool.post(
            port, {SERVE_SESSION_ID: sid, "x-serve-router-session-id": spoofed_sid}
        )
        == owner
    )
    assert {pool.post(port) for _ in range(3)} == {0, 1, 2}
    assert {pool.post(port, {SERVE_SESSION_ID: ""}) for _ in range(3)} == {0, 1, 2}


@pytest.mark.asyncio
async def test_ingress_request_router_forwards_trusted_headers(
    haproxy_api_cleanup, monkeypatch
):
    """Router metadata is forwarded generically, while client-supplied values
    under the router-owned prefix are stripped."""
    monkeypatch.setattr(
        "ray.serve._private.haproxy.RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY",
        True,
    )
    with tempfile.TemporaryDirectory() as temp_dir:
        haproxy_port = find_free_port()
        stats_port = find_free_port()
        replica_port = find_free_port()
        router_port = find_free_port()

        actor_name = "SERVE_REPLICA::app#dep#aaa"
        token_header = SERVE_INGRESS_ROUTER_HEADER_PREFIX + "kv-token-key"
        metadata_header = SERVE_INGRESS_ROUTER_HEADER_PREFIX + "metadata"
        spoofed_only_header = SERVE_INGRESS_ROUTER_HEADER_PREFIX + "spoofed-only"
        multiplexed_model_header = SERVE_MULTIPLEXED_MODEL_ID
        hyphenated_multiplexed_model_header = multiplexed_model_header.replace("_", "-")

        replica, replica_thread = _create_replica_server(
            replica_port, replica_id_header="A"
        )
        router, router_thread, _ = _create_router_server(
            router_port,
            replica_id_to_return=actor_name,
            extra_response={
                RAY_SERVE_INGRESS_REQUEST_ROUTER_OPT_HEADERS_FIELD: {
                    token_header: "trusted-key",
                    metadata_header: "trusted-metadata",
                    multiplexed_model_header: "base:adapter",
                }
            },
        )

        try:
            backend = BackendConfig(
                name="llm",
                path_prefix="/",
                app_name="llm",
                http_health_check_path="/-/healthz",
                servers=[
                    ServerConfig(
                        name="A",
                        host="127.0.0.1",
                        port=replica_port,
                        replica_id=actor_name,
                    ),
                ],
                ingress_request_router_servers=[
                    ServerConfig(name="router", host="127.0.0.1", port=router_port),
                ],
            )

            await _start_router_haproxy(
                temp_dir,
                haproxy_port,
                stats_port,
                {"llm": backend},
                haproxy_api_cleanup,
            )

            resp = requests.post(
                f"http://127.0.0.1:{haproxy_port}/predict",
                json={"prompt": "hello"},
                headers={
                    token_header: "spoofed-key",
                    metadata_header: "spoofed-metadata",
                    spoofed_only_header: "must-be-removed",
                    multiplexed_model_header: "spoofed:adapter",
                    hyphenated_multiplexed_model_header: "spoofed-hyphen:adapter",
                },
                timeout=5,
            )
            assert resp.status_code == 200, resp.text
            assert resp.headers.get(f"echo-{token_header}") == "trusted-key"
            assert resp.headers.get(f"echo-{metadata_header}") == "trusted-metadata"
            assert (
                resp.headers.get(f"echo-{multiplexed_model_header}") == "base:adapter"
            )
            assert f"echo-{hyphenated_multiplexed_model_header}" not in resp.headers
            assert f"echo-{spoofed_only_header}" not in resp.headers

        finally:
            _shutdown_fake_servers(
                (replica, router),
                (replica_thread, router_thread),
            )


def _create_broken_router_server(port: int, status_code: int = 500):
    """Fake /internal/route that always returns ``status_code`` (default 500).
    Used to verify the fail-loud path: a router non-200 must surface to the
    client as 5xx with X-Serve-Reason, not silently fall back to a primary
    backend."""
    app = FastAPI()

    @app.get("/-/healthz")
    async def health():
        return {"status": "OK"}

    @app.post("/internal/route")
    async def route(res: Response):
        res.status_code = status_code
        return {"error": "broken"}

    return _serve_fastapi_app(app, port, _healthz_ready(port))


def _backend_stot(stats_csv: str, backend_name: str) -> int:
    """Pull ``stot`` (cumulative sessions) for the BACKEND aggregate row of
    ``backend_name`` from HAProxy's CSV stats. Returns -1 if not found."""
    lines = stats_csv.splitlines()
    if not lines:
        return -1
    header = lines[0].lstrip("# ").split(",")
    pxname_idx = header.index("pxname")
    svname_idx = header.index("svname")
    stot_idx = header.index("stot")
    for row in lines[1:]:
        parts = row.split(",")
        if (
            len(parts) > stot_idx
            and parts[pxname_idx] == backend_name
            and parts[svname_idx] == "BACKEND"
        ):
            return int(parts[stot_idx] or 0)
    return -1


@pytest.mark.asyncio
async def test_router_failure_fails_loud_with_reason(haproxy_api_cleanup):
    """When ``/internal/route`` returns non-200, HAProxy must return 5xx with
    ``X-Serve-Reason`` rather than silently falling back to the primary
    backend. The primary backend's cumulative session count must stay 0."""
    with tempfile.TemporaryDirectory() as temp_dir:
        haproxy_port = find_free_port()
        stats_port = find_free_port()
        replica_port = find_free_port()
        router_port = find_free_port()

        actor_name = "SERVE_REPLICA::app#dep#aaa"

        replica, replica_thread = _create_replica_server(
            replica_port, replica_id_header="A"
        )
        broken_router, broken_router_thread = _create_broken_router_server(router_port)

        try:
            backend = BackendConfig(
                name="llm",
                path_prefix="/",
                app_name="llm",
                http_health_check_path="/-/healthz",
                servers=[
                    ServerConfig(
                        name="A",
                        host="127.0.0.1",
                        port=replica_port,
                        replica_id=actor_name,
                    ),
                ],
                ingress_request_router_servers=[
                    ServerConfig(name="router", host="127.0.0.1", port=router_port),
                ],
            )

            await _start_router_haproxy(
                temp_dir,
                haproxy_port,
                stats_port,
                {"llm": backend},
                haproxy_api_cleanup,
            )

            # Every dispatch failure must surface as 5xx with a reason
            # label, never as a silent primary-backend fallback. The broken
            # router returns 500 for both empty and non-empty bodies, so
            # both shapes surface the same ``router_non_200`` reason; the
            # body shape is parametrized to pin that empty-body POSTs are
            # routed through the router and not silently bypassed.
            for body_kwargs in (dict(json={"prompt": "hi"}), dict(data="")):
                for _ in range(3):
                    resp = requests.post(
                        f"http://127.0.0.1:{haproxy_port}/predict",
                        timeout=5,
                        **body_kwargs,
                    )
                    assert resp.status_code == 503, resp.text
                    assert (
                        resp.headers.get("X-Serve-Reason") == "router_non_200"
                    ), resp.headers

            stats_csv = requests.get(
                f"http://127.0.0.1:{stats_port}/stats;csv", timeout=5
            ).text
            assert _backend_stot(stats_csv, "llm") == 0, stats_csv
            assert (
                _backend_stot(stats_csv, "llm-via-ingress-request-router") == 0
            ), stats_csv
        finally:
            _shutdown_fake_servers(
                (replica, broken_router), (replica_thread, broken_router_thread)
            )


@pytest.mark.asyncio
@pytest.mark.parametrize("ingress_router_fallback", [False, True])
async def test_pin_miss_falls_back_to_fallback_server(
    haproxy_api_cleanup, ingress_router_fallback
):
    """When the router pins a replica_id that is not in HAProxy's server map
    (the brief membership gap right after an app becomes RUNNING, where the
    router's in-process view runs ahead of HAProxy's config reload), HAProxy
    must hand the request to the fallback Serve proxy instead of returning 503.
    The primary backend must not be load-balanced into, since that would break
    session affinity."""
    with tempfile.TemporaryDirectory() as temp_dir:
        haproxy_port = find_free_port()
        stats_port = find_free_port()
        replica_port = find_free_port()
        fallback_port = find_free_port()
        router_port = find_free_port()

        actor_name = "SERVE_REPLICA::app#dep#aaa"
        # The router names a replica that is NOT among the configured servers,
        # simulating HAProxy lagging the router's freshly-updated view.
        unknown_actor_name = "SERVE_REPLICA::app#dep#not_loaded_yet"

        replica, replica_thread = _create_replica_server(
            replica_port, replica_id_header="A"
        )
        fallback, fallback_thread = _create_replica_server(
            fallback_port, replica_id_header="FALLBACK"
        )
        router, router_thread, _ = _create_router_server(
            router_port, replica_id_to_return=unknown_actor_name
        )

        try:
            backend = BackendConfig(
                name="llm",
                path_prefix="/",
                app_name="llm",
                http_health_check_path="/-/healthz",
                servers=[
                    ServerConfig(
                        name="A",
                        host="127.0.0.1",
                        port=replica_port,
                        replica_id=actor_name,
                    ),
                ],
                ingress_request_router_servers=[
                    ServerConfig(name="router", host="127.0.0.1", port=router_port),
                ],
                fallback_server=ServerConfig(
                    name="fallback",
                    host="127.0.0.1",
                    port=fallback_port,
                ),
                ingress_router_fallback=ingress_router_fallback,
            )

            await _start_router_haproxy(
                temp_dir,
                haproxy_port,
                stats_port,
                {"llm": backend},
                haproxy_api_cleanup,
            )

            # The fallback is a `backup` server, so the /-/healthz wait above
            # (satisfied by the primary replica alone) does not gate it. Before
            # its health check passes, a pin-miss use-server is skipped and the
            # request load-balances onto the primary replica; once it passes,
            # every pin-miss POST lands on the fallback proxy. Require several
            # consecutive FALLBACK responses so a transient health-check flap
            # during warmup retries here instead of failing an assertion.
            def _pin_miss_consistently_reaches_fallback():
                for _ in range(3):
                    resp = requests.post(
                        f"http://127.0.0.1:{haproxy_port}/predict",
                        json={"prompt": "hi"},
                        timeout=5,
                    )
                    if (
                        resp.status_code != 200
                        or resp.headers.get("x-replica-id") != "FALLBACK"
                    ):
                        return False
                return True

            await async_wait_for_condition(
                _pin_miss_consistently_reaches_fallback, timeout=10
            )

            # A pin-miss must route via the router backend, never through the
            # plain primary backend (a silent router bypass). The router backend
            # carries the fallback-served sessions; the plain backend stays 0.
            stats_csv = requests.get(
                f"http://127.0.0.1:{stats_port}/stats;csv", timeout=5
            ).text
            assert _backend_stot(stats_csv, "llm") == 0, stats_csv
            assert (
                _backend_stot(stats_csv, "llm-via-ingress-request-router") >= 3
            ), stats_csv
        finally:
            _shutdown_fake_servers(
                (replica, fallback, router),
                (replica_thread, fallback_thread, router_thread),
            )


@pytest.mark.asyncio
async def test_graceful_reload(haproxy_api_cleanup):
    """Test that graceful reload preserves long-running connections."""

    with tempfile.TemporaryDirectory() as temp_dir:
        # Setup ports
        haproxy_port = 8000
        backend_port = 8404
        stats_port = 8405

        # Create and start a backend server
        backend_server, backend_thread = create_test_backend_server(backend_port)

        # Configure HAProxy

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=haproxy_port,
                keep_alive_timeout_s=58,
            ),
            stats_port=stats_port,
            inject_process_id_header=True,  # Enable for testing graceful reload
            reload_id=f"initial-{int(time.time() * 1000)}",  # Set initial reload ID
            socket_path=os.path.join(temp_dir, "admin.sock"),
        )

        backend_config = BackendConfig(
            name="test_backend",
            path_prefix="/",
            app_name="test_app",
            servers=[ServerConfig(name="backend", host="127.0.0.1", port=backend_port)],
            timeout_http_keep_alive_s=58,
        )

        config_file_path = os.path.join(temp_dir, "haproxy.cfg")

        api = HAProxyApi(
            cfg=config,
            backend_configs={"test_backend": backend_config},
            config_file_path=config_file_path,
        )

        haproxy_api_cleanup(api)

        try:
            await api.start()

            # Wait for HAProxy to be ready (check stat endpoint)
            def check_stats_ready():
                try:
                    response = requests.get(
                        f"http://127.0.0.1:{config.stats_port}/stats", timeout=2
                    )
                    return response.status_code == 200
                except Exception:
                    return False

            wait_for_condition(check_stats_ready, timeout=10, retry_interval_ms=100)

            # Track slow request results
            slow_results = []
            request_started = threading.Event()

            slow_thread = threading.Thread(
                target=make_test_request,
                args=[f"http://127.0.0.1:{haproxy_port}/slow"],
                kwargs={
                    "track_results": slow_results,
                    "signal_started": request_started,
                },
            )

            slow_thread.start()
            wait_for_condition(
                lambda: request_started.is_set(), timeout=5, retry_interval_ms=10
            )

            assert api._proc is not None
            original_pid = api._proc.pid

            await api._graceful_reload()

            assert api._proc is not None
            new_pid = api._proc.pid

            def check_for_new_reload_id():
                fast_response = requests.get(
                    f"http://127.0.0.1:{haproxy_port}/fast", timeout=5
                )

                # Reload ID should always match what exists in the config.
                return (
                    fast_response.headers.get("x-haproxy-reload-id")
                    == api.cfg.reload_id
                    and fast_response.status_code == 200
                )

            wait_for_condition(
                check_for_new_reload_id, timeout=5, retry_interval_ms=100
            )

            slow_thread.join(timeout=10)

            assert (
                original_pid != new_pid
            ), "Process should have been reloaded with new PID"

            wait_for_condition(
                lambda: not process_exists(original_pid),
                timeout=15,
                retry_interval_ms=100,
            )

            assert len(slow_results) == 1, "Slow request should have completed"

            result = slow_results[0]
            assert "error" not in result, f"Slow request failed: {result.get('error')}"
            assert result["status"] == 200, "Slow request should have succeeded"
            assert result["duration"] >= 3.0, "Slow request should have taken full time"
            assert (
                b"Slow response completed" in result["content"]
            ), "Slow request should have completed"

        finally:
            # Backend server cleanup
            try:
                backend_server.should_exit = True
                backend_thread.join(timeout=5)  # Wait for thread to finish
            except Exception as e:
                print(f"Error occurred while shutting down server stub. Error: {e}")


@pytest.mark.asyncio
async def test_start(haproxy_api_cleanup):
    """Test HAProxy start functionality."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        # Create HAProxy config
        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
                keep_alive_timeout_s=58,
            ),
            stats_port=8404,
            pass_health_checks=True,
            socket_path=socket_path,
            has_received_routes=True,
            has_received_servers=True,
        )

        # Add a backend so routes are populated
        backend = BackendConfig(
            name="test_backend",
            path_prefix="/",
            app_name="test_app",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )

        api = HAProxyApi(
            cfg=config,
            backend_configs={"test_backend": backend},
            config_file_path=config_file_path,
        )

        haproxy_api_cleanup(api)

        await api.start()

        assert api._proc is not None, "HAProxy process should exist"
        assert api._is_running(), "HAProxy should be running"

        # The admin socket should only be accessible to its owner.
        assert stat.S_IMODE(os.stat(socket_path).st_mode) == 0o600

        # Verify config file contains expected content
        with open(config_file_path, "r") as f:
            config_content = f.read()
            assert "frontend http_frontend" in config_content
            assert f"bind 127.0.0.1:{config.frontend_port}" in config_content
            assert "acl healthcheck path -i /-/healthz" in config_content

        health_response = requests.get(
            f"http://127.0.0.1:{config.frontend_port}/-/healthz", timeout=5
        )
        assert (
            health_response.status_code == 503
        ), "Health check with no servers up should return 503"

        await api.stop()
        assert api._proc is None
        assert not api._is_running()


def _proc_environ(pid: int) -> dict:
    with open(f"/proc/{pid}/environ", "rb") as f:
        entries = f.read().decode().split("\0")
    return dict(entry.split("=", 1) for entry in entries if entry)


@pytest.mark.skipif(sys.platform != "linux", reason="Reads /proc/<pid>/environ.")
@pytest.mark.asyncio
async def test_start_and_reload_in_private_dir(haproxy_api_cleanup, monkeypatch):
    """Start and reload work with owner-only files, and HAProxy never inherits
    the Serve actor's secrets."""
    monkeypatch.setenv("RAY_AUTH_TOKEN", "secret")
    monkeypatch.setenv("HF_TOKEN", "secret")

    with tempfile.TemporaryDirectory() as temp_dir:
        config = HAProxyConfig(
            http_options=HTTPOptions(host="127.0.0.1", port=find_free_port()),
            stats_port=find_free_port(),
            pass_health_checks=True,
            socket_path=os.path.join(temp_dir, "admin.sock"),
            metrics_socket_path=os.path.join(temp_dir, "metrics.sock"),
            server_state_base=temp_dir,
            server_state_file=os.path.join(temp_dir, "server-state"),
            has_received_routes=True,
            has_received_servers=True,
        )
        backend = BackendConfig(
            name="test_backend",
            path_prefix="/",
            app_name="test_app",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )
        api = HAProxyApi(
            cfg=config,
            backend_configs={"test_backend": backend},
            config_file_path=os.path.join(temp_dir, "haproxy.cfg"),
        )
        haproxy_api_cleanup(api)

        await api.start()
        started_pid = api._proc.pid
        assert _proc_environ(started_pid).keys() <= {"PATH", "LD_LIBRARY_PATH", "TZ"}

        await api._graceful_reload()
        assert api._proc.pid != started_pid
        assert _proc_environ(api._proc.pid).keys() <= {"PATH", "LD_LIBRARY_PATH", "TZ"}

        for name in os.listdir(temp_dir):
            assert stat.S_IMODE(os.stat(os.path.join(temp_dir, name)).st_mode) == 0o600

        # A restarted manager reuses the directory it left behind.
        HAProxyApi(cfg=config, config_file_path=api.config_file_path)


def test_relative_path_overrides(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    HAProxyApi(
        cfg=HAProxyConfig(
            socket_path="node/admin.sock",
            metrics_socket_path="node/metrics.sock",
        ),
        config_file_path="node/haproxy.cfg",
    )

    assert stat.S_IMODE(os.stat(tmp_path / "node").st_mode) == 0o700
    assert os.path.exists(tmp_path / "node" / "500.http")


def test_symlinked_parent_is_resolved_once(tmp_path):
    """A symlink above the runtime directory (/tmp on macOS) is followed once and
    the resolved path kept, so repointing it later changes nothing."""
    real = tmp_path / "real"
    real.mkdir(0o700)
    (tmp_path / "link").symlink_to(real)

    api = HAProxyApi(
        cfg=HAProxyConfig(
            socket_path=str(tmp_path / "link" / "node" / "admin.sock"),
            metrics_socket_path=str(tmp_path / "link" / "node" / "metrics.sock"),
        ),
        config_file_path=str(tmp_path / "link" / "node" / "haproxy.cfg"),
    )

    resolved = os.path.realpath(real)
    assert api.config_file_path == os.path.join(resolved, "node", "haproxy.cfg")
    assert api.cfg.socket_path == os.path.join(resolved, "node", "admin.sock")


@pytest.mark.parametrize(
    "name, accepted",
    [
        ("haproxy.cfg", False),
        ("haproxy.cfg.lock", False),
        ("500.http", False),
        ("ingress_request_router.lua", False),
        ("router_application.lua", False),
        ("notes.txt", True),
    ],
)
def test_existing_runtime_files_are_checked_at_init(tmp_path, name, accepted):
    """A group-writable file HAProxy would load is refused; an unrelated one in
    the same directory is not HAProxy's business."""
    existing = tmp_path / name
    existing.write_text("left behind")
    existing.chmod(0o664)

    def make_api():
        return HAProxyApi(
            cfg=HAProxyConfig(
                socket_path=str(tmp_path / "admin.sock"),
                metrics_socket_path=str(tmp_path / "metrics.sock"),
            ),
            config_file_path=str(tmp_path / "haproxy.cfg"),
        )

    if accepted:
        make_api()
    else:
        with pytest.raises(PermissionError, match="Refusing to use"):
            make_api()


def test_unsafe_metrics_socket_dir_is_rejected_at_init(tmp_path):
    """The metrics directory is validated with the rest, so HAProxy never starts
    with a config that logs to a directory another user controls."""
    unsafe = tmp_path / "shared"
    unsafe.mkdir()
    unsafe.chmod(0o777)
    private = tmp_path / "private"

    config = HAProxyConfig(
        socket_path=str(private / "admin.sock"),
        metrics_enabled=True,
        metrics_socket_path=str(unsafe / "metrics.sock"),
    )
    with pytest.raises(PermissionError, match="Refusing to use"):
        HAProxyApi(cfg=config, config_file_path=str(private / "haproxy.cfg"))


def _call_wsgi(app, path: str, method: str = "GET") -> Tuple[str, bytes]:
    """Call a WSGI app directly and return (status line, body)."""
    path, _, query = path.partition("?")
    captured = {}

    def start_response(status, headers):
        captured["status"] = status

    environ = {"REQUEST_METHOD": method, "PATH_INFO": path, "QUERY_STRING": query}
    body = b"".join(app(environ, start_response))
    return captured["status"], body


@pytest.mark.asyncio
@pytest.mark.parametrize("enable_hap_optimization", [True, False])
async def test_metrics_auth_required_moves_exporter_to_unix_socket(
    haproxy_api_cleanup, enable_hap_optimization
):
    """With metrics_auth_required, HAProxy binds neither the metrics nor the
    stats port. The exporter and stats page answer only on a 0600 unix socket,
    which make_exporter_proxy_app forwards to, and keep answering after a
    reload hands the socket to a new HAProxy process: with -x when
    enable_hap_optimization is on, with a plain -sf when it is off."""
    with tempfile.TemporaryDirectory() as temp_dir:
        metrics_port = find_free_port()
        stats_port = find_free_port()
        exporter_socket_path = os.path.join(temp_dir, "exporter.sock")
        config = HAProxyConfig(
            http_options=HTTPOptions(host="127.0.0.1", port=find_free_port()),
            metrics_port=metrics_port,
            stats_port=stats_port,
            socket_path=os.path.join(temp_dir, "admin.sock"),
            enable_hap_optimization=enable_hap_optimization,
            server_state_base=temp_dir,
            server_state_file=os.path.join(temp_dir, "server-state"),
            metrics_auth_required=True,
            exporter_socket_path=exporter_socket_path,
            has_received_routes=True,
            has_received_servers=True,
        )
        api = HAProxyApi(
            cfg=config, config_file_path=os.path.join(temp_dir, "haproxy.cfg")
        )
        haproxy_api_cleanup(api)
        await api.start()

        with open(api.config_file_path) as f:
            config_content = f.read()
        assert f"bind unix@{exporter_socket_path} mode 600" in config_content
        assert "frontend prometheus" not in config_content
        assert "listen stats" not in config_content
        assert stat.S_IMODE(os.stat(exporter_socket_path).st_mode) == 0o600
        for port in (metrics_port, stats_port):
            with pytest.raises(requests.ConnectionError):
                requests.get(f"http://127.0.0.1:{port}/", timeout=2)

        app = haproxy.make_exporter_proxy_app(config)

        def assert_both_pages_answer():
            status, body = _call_wsgi(app, "/metrics")
            assert status.startswith("200")
            assert b"haproxy_process_" in body
            status, body = _call_wsgi(app, "/stats;csv")
            assert status.startswith("200")
            assert body.startswith(b"# pxname")

        assert_both_pages_answer()
        assert _call_wsgi(app, "/other")[0].startswith("404")
        assert _call_wsgi(app, "/metrics", method="POST")[0].startswith("404")

        old_pid = api._proc.pid
        await api.reload()
        assert api._proc.pid != old_pid
        assert_both_pages_answer()

        await api.stop()
        assert _call_wsgi(app, "/metrics")[0].startswith("503")


def test_exporter_proxy_app_retries_after_dropped_connection():
    """An -sf reload can reset a connection still queued on the old HAProxy
    worker. The proxy app retries once and gets the new worker's answer."""
    with tempfile.TemporaryDirectory() as temp_dir:
        socket_path = os.path.join(temp_dir, "exporter.sock")
        connections = []

        class Handler(socketserver.StreamRequestHandler):
            def handle(self):
                connections.append(1)
                if len(connections) == 1:
                    return  # Close without answering, like a reset listener.
                self.rfile.readline()
                self.wfile.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
                    b"Content-Length: 2\r\nConnection: close\r\n\r\nok"
                )

        server = socketserver.ThreadingUnixStreamServer(socket_path, Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            app = haproxy.make_exporter_proxy_app(
                HAProxyConfig(exporter_socket_path=socket_path)
            )
            assert _call_wsgi(app, "/metrics") == ("200 OK", b"ok")
        finally:
            server.shutdown()
            server.server_close()
        assert len(connections) == 2


@pytest.mark.asyncio
async def test_get_running_pid_matches_live_proc(haproxy_api_cleanup):
    """`_get_running_pid` parses real `show info` and returns the forked pid.

    Guards the reload-takeover gate against a `show info` format change that the
    hard-coded fakes in test_haproxy_process_manager.py can't catch.
    """
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        config = HAProxyConfig(
            http_options=HTTPOptions(host="127.0.0.1", port=8000),
            stats_port=8404,
            socket_path=socket_path,
            has_received_routes=True,
            has_received_servers=True,
        )
        backend = BackendConfig(
            name="test_backend",
            path_prefix="/",
            app_name="test_app",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )
        api = HAProxyApi(
            cfg=config,
            backend_configs={"test_backend": backend},
            config_file_path=config_file_path,
        )
        haproxy_api_cleanup(api)

        await api.start()
        # The socket's `show info` must report the pid we forked.
        assert await api._get_running_pid() == api._proc.pid

        await api.stop()
        # Socket is gone once stopped, so the pid is unknown.
        assert await api._get_running_pid() is None


@pytest.mark.asyncio
async def test_stop(haproxy_api_cleanup):
    """Test HAProxy stop functionality."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
            ),
            stats_port=8404,
            socket_path=os.path.join(temp_dir, "admin.sock"),
        )

        api = HAProxyApi(cfg=config, config_file_path=config_file_path)

        haproxy_api_cleanup(api)

        # Start HAProxy
        await api.start()

        haproxy_api_cleanup(api)

        await api.stop()

        # Verify it's stopped
        assert not api._is_running(), "HAProxy should be stopped after shutdown"


@pytest.mark.asyncio
@pytest.mark.parametrize("current_error", [OSError, RuntimeError])
async def test_stop_continues_after_cleanup_errors(
    tmp_path, monkeypatch, caplog, current_error
):
    api = _make_api(tmp_path, {})
    current, remaining, failing = [
        mock.Mock(returncode=None, wait=mock.AsyncMock()) for _ in range(3)
    ]
    api._proc = current
    # stop() pops from the end, so the failing worker is processed first.
    api._old_procs = [remaining, failing]
    current.wait.side_effect = current_error("current worker wait failed")
    failing.wait.side_effect = OSError("old worker wait failed")
    monkeypatch.setattr(haproxy.logger, "handlers", [caplog.handler])

    await api.stop()

    assert api._proc is None
    assert not api._old_procs
    for proc in (current, failing, remaining):
        proc.kill.assert_called_once_with()
        proc.wait.assert_awaited_once_with()
    assert (
        haproxy.logger.name,
        logging.ERROR,
        "Error during HAProxy shutdown: current worker wait failed",
    ) in caplog.record_tuples
    assert (
        haproxy.logger.name,
        logging.WARNING,
        "Error killing old HAProxy process: old worker wait failed",
    ) in caplog.record_tuples


@pytest.mark.asyncio
@pytest.mark.parametrize("worker", ["current", "old"])
async def test_stop_propagates_cancellation(tmp_path, worker):
    api = _make_api(tmp_path, {})
    proc = mock.Mock(
        returncode=None, wait=mock.AsyncMock(side_effect=asyncio.CancelledError)
    )
    if worker == "current":
        api._proc = proc
    else:
        api._old_procs = [proc]

    with pytest.raises(asyncio.CancelledError):
        await api.stop()

    assert api._proc is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pause_at",
    ["_wait_for_hap_availability", "_save_server_state", "_start_and_wait_for_haproxy"],
)
async def test_stop_during_graceful_reload(tmp_path, pause_at):
    api = _make_api(tmp_path, {})
    api.cfg.enable_hap_optimization = True
    draining, old, new = [
        mock.Mock(pid=pid, returncode=None, wait=mock.AsyncMock())
        for pid in (111, 222, 333)
    ]
    api._old_procs = [draining]
    api._proc = old
    api._is_our_haproxy = mock.Mock(return_value=True)
    api._soft_stop_old_procs = mock.Mock()
    paused = asyncio.Event()
    resume = asyncio.Event()

    def check_not_installed():
        # The reload must reap its own spawn before stop takes over.
        assert api._proc is old

    new.kill.side_effect = check_not_installed

    async def pause(*args):
        paused.set()
        await resume.wait()
        return new

    api._wait_for_hap_availability = mock.AsyncMock()
    api._save_server_state = mock.AsyncMock()
    api._start_and_wait_for_haproxy = mock.AsyncMock(return_value=new)
    getattr(api, pause_at).side_effect = pause

    reload_task = asyncio.create_task(api._graceful_reload())
    await asyncio.wait_for(paused.wait(), timeout=5)
    # set() queues the reload. stop() runs before the reload resumes.
    resume.set()
    await api.stop()
    await asyncio.wait_for(reload_task, timeout=5)

    assert api._proc is None
    assert not api._old_procs
    # Neither a queued reload nor another stop can take ownership again.
    await api.reload()
    await api.stop()
    for proc in (draining, old):
        proc.kill.assert_called_once()
        proc.wait.assert_awaited_once()
    api._soft_stop_old_procs.assert_not_called()
    if pause_at == "_start_and_wait_for_haproxy":
        api._start_and_wait_for_haproxy.assert_awaited_once()
        new.kill.assert_called_once()
        new.wait.assert_awaited_once()
    else:
        api._start_and_wait_for_haproxy.assert_not_awaited()
    if pause_at == "_wait_for_hap_availability":
        api._save_server_state.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_kills_haproxy_process(haproxy_api_cleanup):
    """Test that stop() properly kills the HAProxy subprocess."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
            ),
            stats_port=8404,
            socket_path=os.path.join(temp_dir, "admin.sock"),
        )

        api = HAProxyApi(cfg=config, config_file_path=config_file_path)
        haproxy_api_cleanup(api)

        # Start HAProxy
        await api.start()
        assert api._proc is not None, "HAProxy process should exist after start"

        haproxy_pid = api._proc.pid
        assert process_exists(haproxy_pid), "HAProxy process should be running"

        # Stop HAProxy
        await api.stop()

        # Verify the process is killed
        assert api._proc is None, "HAProxy proc should be None after stop"

        # Wait a bit for process cleanup
        def haproxy_process_killed():
            return not process_exists(haproxy_pid)

        wait_for_condition(
            haproxy_process_killed,
            timeout=1,
            retry_interval_ms=100,
        )


@pytest.mark.asyncio
async def test_get_stats_integration(haproxy_api_cleanup):
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        # Create test backend servers
        backend_port1 = 9900
        backend_port2 = 9901
        backend_server1, backend_thread1 = create_test_backend_server(backend_port1)
        backend_server2, backend_thread2 = create_test_backend_server(backend_port2)

        # Configure HAProxy with multiple backends
        config = HAProxyConfig(
            http_options=HTTPOptions(
                port=8000,
                keep_alive_timeout_s=58,
            ),
            socket_path=socket_path,
            stats_port=8404,
        )

        backend_configs = {
            "test_backend1": BackendConfig(
                name="test_backend1",
                path_prefix="/api",
                app_name="test_app1",
                servers=[
                    ServerConfig(name="server1", host="127.0.0.1", port=backend_port1)
                ],
                timeout_http_keep_alive_s=58,
            ),
            "test_backend2": BackendConfig(
                name="test_backend2",
                path_prefix="/web",
                app_name="test_app2",
                servers=[
                    ServerConfig(name="server2", host="127.0.0.1", port=backend_port2)
                ],
                timeout_http_keep_alive_s=58,
            ),
        }

        api = HAProxyApi(
            cfg=config,
            backend_configs=backend_configs,
            config_file_path=config_file_path,
        )

        haproxy_api_cleanup(api)

        try:
            # Start HAProxy
            await api.start()

            # Wait for HAProxy to be ready
            wait_for_condition(
                lambda: check_haproxy_ready(config.stats_port),
                timeout=10,
                retry_interval_ms=500,
            )

            # Make some API calls to generate sessions and traffic
            request_threads = []

            for i in range(3):
                thread = threading.Thread(
                    target=make_test_request,
                    args=[f"http://127.0.0.1:{config.frontend_port}/api/slow"],
                )
                thread.start()
                request_threads.append(thread)

            for i in range(3):
                thread = threading.Thread(
                    target=make_test_request,
                    args=[f"http://127.0.0.1:{config.frontend_port}/web/slow"],
                )
                thread.start()
                request_threads.append(thread)

            # Get actual stats
            async def two_servers_up():
                stats = await api.get_haproxy_stats()
                return stats.active_servers == 2

            await async_wait_for_condition(
                two_servers_up, timeout=10, retry_interval_ms=200
            )

            async def wait_for_running():
                return await api.is_running()

            await async_wait_for_condition(
                wait_for_running, timeout=10, retry_interval_ms=200
            )

            all_stats = await api.get_all_stats()
            haproxy_stats = await api.get_haproxy_stats()

            # Assert against the expected stub with exact values
            assert (
                len(all_stats) == 2
            ), f"Should have exactly 2 backends, got {len(all_stats)}"
            assert (
                haproxy_stats.total_backends == 2
            ), f"Should have exactly 2 backends, got {haproxy_stats.total_backends}"
            assert (
                haproxy_stats.total_servers == 2
            ), f"Should have exactly 2 servers, got {haproxy_stats.total_servers}"
            assert (
                haproxy_stats.active_servers == 2
            ), f"Should have exactly 2 active servers, got {haproxy_stats.active_servers}"

            # Wait for request threads to complete
            for thread in request_threads:
                thread.join(timeout=1)
        finally:
            # Stop HAProxy
            await api.stop()

            # Cleanup backend servers
            try:
                backend_server1.should_exit = True
                backend_server2.should_exit = True
                backend_thread1.join(timeout=5)  # Wait for the thread to finish
                backend_thread2.join(timeout=5)  # Wait for the thread to finish
            except Exception as e:
                print(f"Error cleaning up backend servers: {e}")


@pytest.mark.asyncio
async def test_update_and_reload(haproxy_api_cleanup):
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        backend = BackendConfig(
            name="backend",
            path_prefix="/",
            app_name="backend_app",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
            ),
            stats_port=8404,
            socket_path=socket_path,
        )

        api = HAProxyApi(
            cfg=config,
            backend_configs={backend.name: backend},
            config_file_path=config_file_path,
        )

        await api.start()
        haproxy_api_cleanup(api)

        with open(config_file_path, "r") as f:
            actual_content = f.read()
            assert "backend_2" not in actual_content

        original_proc = api._proc
        original_pid = original_proc.pid

        # Add another backend
        backend2 = BackendConfig(
            name="backend_2",
            path_prefix="/",
            app_name="backend_app_2",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )

        api.set_backend_configs({backend.name: backend, backend2.name: backend2})
        await api.reload()

        assert api._proc is not None
        assert api._proc.pid != original_pid

        with open(config_file_path, "r") as f:
            actual_content = f.read()
            assert "backend_2" in actual_content

        wait_for_condition(
            lambda: not process_exists(original_pid),
            timeout=5,
            retry_interval_ms=100,
        )


@pytest.mark.asyncio
async def test_haproxy_start_should_throw_error_when_already_running(
    haproxy_api_cleanup,
):
    """Test that HAProxy throws an error when trying to start on an already-used port (SO_REUSEPORT disabled)."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
            ),
            stats_port=8404,
            socket_path=socket_path,
            enable_so_reuseport=False,  # Disable SO_REUSEPORT
        )

        api = HAProxyApi(cfg=config, config_file_path=config_file_path)
        haproxy_api_cleanup(api)

        # Start HAProxy with SO_REUSEPORT disabled
        await api.start()

        assert api._proc is not None, "HAProxy process should be running"
        first_pid = api._proc.pid

        # Verify we can't start another instance on the same port (SO_REUSEPORT disabled)
        config2 = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=config.frontend_port,  # Same port
            ),
            stats_port=8404,
            socket_path=os.path.join(temp_dir, "admin2.sock"),
            enable_so_reuseport=False,  # Disable SO_REUSEPORT
        )

        api2 = HAProxyApi(
            cfg=config2, config_file_path=os.path.join(temp_dir, "haproxy2.cfg")
        )

        # This should fail because SO_REUSEPORT is disabled
        with pytest.raises(RuntimeError, match="(Address already in use)"):
            await api2.start()

        # Cleanup first instance
        await api.stop()
        assert not process_exists(first_pid), "HAProxy process should be stopped"


@pytest.mark.asyncio
async def test_toggle_health_checks(haproxy_api_cleanup):
    """Test that disable()/enable() toggle HAProxy health checks end-to-end."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        backend = BackendConfig(
            name="backend",
            path_prefix="/",
            app_name="backend_app",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
            ),
            stats_port=8404,
            socket_path=socket_path,
            inject_process_id_header=True,
            has_received_routes=True,
            has_received_servers=True,
        )

        # Start a real backend server so HAProxy can mark the server UP
        backend_server, backend_thread = create_test_backend_server(9999)
        try:
            api = HAProxyApi(
                cfg=config,
                backend_configs={backend.name: backend},
                config_file_path=config_file_path,
            )

            await api.start()
            haproxy_api_cleanup(api)

            # Verify HAProxy is running
            assert api._is_running(), "HAProxy should be running"

            # Health requires servers; wait until health passes
            def health_ok():
                resp = requests.get(
                    f"http://127.0.0.1:{config.frontend_port}{config.health_check_endpoint}",
                    timeout=5,
                )
                return resp.status_code == 200

            wait_for_condition(health_ok, timeout=10)

            # Verify a config file contains health check enabled
            with open(api.config_file_path, "r") as f:
                config_content = f.read()
                assert (
                    "http-request return status 200" in config_content
                ), "Health checks should be enabled in config"

            # Disable health checks
            await api.disable()

            # Verify HAProxy is still running after calling disable()
            assert api._is_running(), "HAProxy should still be running after disable"

            # Config should now deny the health endpoint
            with open(api.config_file_path, "r") as f:
                config_content = f.read()
                assert (
                    "http-request return status 503" in config_content
                ), "Health checks should be disabled in config"

            def health_check_condition(status_code: int):
                # Test health check endpoint now fails
                health_response = requests.get(
                    f"http://127.0.0.1:{config.frontend_port}{config.health_check_endpoint}",
                    timeout=5,
                )

                return health_response.status_code == status_code

            wait_for_condition(health_check_condition, timeout=2, status_code=503)

            # Re-enable health checks
            await api.enable()

            # Config should contain the 200 response again
            with open(api.config_file_path, "r") as f:
                config_content = f.read()
                assert (
                    "http-request return status 200" in config_content
                ), "Health checks should be re-enabled in config"

            wait_for_condition(health_check_condition, timeout=5, status_code=200)

        finally:
            backend_server.should_exit = True
            backend_thread.join(timeout=5)


@pytest.mark.asyncio
async def test_health_endpoint_or_logic_multiple_backends(haproxy_api_cleanup):
    """Test that the health endpoint returns 200 if ANY backend has at least one server UP (OR logic)."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")
        backend1_port = 9996
        backend2_port = 9997

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
            ),
            stats_port=8404,
            socket_path=socket_path,
            has_received_routes=True,
            has_received_servers=True,
        )

        backend1 = BackendConfig(
            name="backend1",
            path_prefix="/api1",
            servers=[
                ServerConfig(name="server1", host="127.0.0.1", port=backend1_port)
            ],
            health_check_fall=1,
            health_check_rise=1,
            health_check_inter="1s",
        )

        backend2 = BackendConfig(
            name="backend2",
            path_prefix="/api2",
            servers=[
                ServerConfig(name="server2", host="127.0.0.1", port=backend2_port)
            ],
            health_check_fall=1,
            health_check_rise=1,
            health_check_inter="1s",
        )

        backend1_server, backend1_thread = create_test_backend_server(backend1_port)
        backend2_server, backend2_thread = create_test_backend_server(backend2_port)

        try:
            api = HAProxyApi(
                cfg=config,
                backend_configs={backend1.name: backend1, backend2.name: backend2},
                config_file_path=config_file_path,
            )

            await api.start()
            haproxy_api_cleanup(api)

            # Wait for health check to pass (both servers are UP)
            def health_ok():
                resp = requests.get(
                    f"http://127.0.0.1:{config.frontend_port}{config.health_check_endpoint}",
                    timeout=5,
                )
                return resp.status_code == 200

            wait_for_condition(health_ok, timeout=10, retry_interval_ms=200)

            # Verify health check returns 200 when both servers are UP
            health_response = requests.get(
                f"http://127.0.0.1:{config.frontend_port}{config.health_check_endpoint}",
                timeout=5,
            )
            assert (
                health_response.status_code == 200
            ), "Health check should return 200 when both servers are UP"
            assert b"success" in health_response.content

            # Stop backend1 server
            backend1_server.should_exit = True
            backend1_thread.join(timeout=5)

            # Wait a bit for HAProxy to detect backend1 is down
            await asyncio.sleep(2)

            # Verify health check STILL returns 200 (backend2 is still UP - OR logic)
            health_response = requests.get(
                f"http://127.0.0.1:{config.frontend_port}{config.health_check_endpoint}",
                timeout=5,
            )
            assert (
                health_response.status_code == 200
            ), "Health check should return 200 when at least one backend (backend2) is UP (OR logic)"
            assert b"success" in health_response.content

            # Stop backend2 server as well
            backend2_server.should_exit = True
            backend2_thread.join(timeout=5)

            # Wait for health check to fail (both servers are DOWN)
            def health_fails():
                resp = requests.get(
                    f"http://127.0.0.1:{config.frontend_port}{config.health_check_endpoint}",
                    timeout=5,
                )
                return resp.status_code == 503

            wait_for_condition(health_fails, timeout=10, retry_interval_ms=200)

            # Verify health check returns 503 when ALL servers are DOWN
            health_response = requests.get(
                f"http://127.0.0.1:{config.frontend_port}{config.health_check_endpoint}",
                timeout=5,
            )
            assert (
                health_response.status_code == 503
            ), "Health check should return 503 when all servers are DOWN"
            assert b"Service Unavailable" in health_response.content

            await api.stop()
        finally:
            # Cleanup
            try:
                if not backend1_server.should_exit:
                    backend1_server.should_exit = True
                    backend1_thread.join(timeout=5)
            except Exception:
                pass
            try:
                if not backend2_server.should_exit:
                    backend2_server.should_exit = True
                    backend2_thread.join(timeout=5)
            except Exception:
                pass


@pytest.mark.asyncio
async def test_errorfile_creation_and_config(haproxy_api_cleanup):
    """Test that the errorfile is created and configured correctly for both 502 and 504."""
    with tempfile.TemporaryDirectory() as temp_dir:
        # HAProxyApi resolves symlinks above its directory (/var on macOS).
        temp_dir = os.path.realpath(temp_dir)
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        # Launch a simple backend server with /fast endpoint
        backend_port = 9107
        backend_server, backend_thread = create_test_backend_server(backend_port)

        # Configure HAProxy with one backend under root ('/') so upstream sees '/fast'
        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
                keep_alive_timeout_s=58,
            ),
            stats_port=8404,
            socket_path=socket_path,
        )

        api = HAProxyApi(cfg=config, config_file_path=config_file_path)
        haproxy_api_cleanup(api)

        # Verify the error file was created during initialization
        expected_error_file_path = os.path.join(temp_dir, "500.http")
        assert os.path.exists(
            expected_error_file_path
        ), "Error file 500.http should be created"
        assert (
            api.cfg.error_file_path == expected_error_file_path
        ), "Error file path should be set in config"

        # Verify the error file content
        with open(expected_error_file_path, "r") as ef:
            error_content = ef.read()
            assert (
                "HTTP/1.1 500 Internal Server Error" in error_content
            ), "Error file should contain 500 status"
            assert (
                "Content-Type: text/plain" in error_content
            ), "Error file should contain content-type header"
            assert (
                "Internal Server Error" in error_content
            ), "Error file should contain error message"

        # Start HAProxy and verify config contains errorfile directives
        await api.start()

        # Verify config file contains errorfile directives for 502, 503 and 504 pointing to the same file
        with open(config_file_path, "r") as f:
            config_content = f.read()
            assert (
                f"errorfile 502 {expected_error_file_path}" in config_content
            ), "HAProxy config should contain 502 errorfile directive"
            assert (
                f"errorfile 503 {expected_error_file_path}" in config_content
            ), "HAProxy config should contain 503 errorfile directive"
            assert (
                f"errorfile 504 {expected_error_file_path}" in config_content
            ), "HAProxy config should contain 504 errorfile directive"

        await api.stop()
        backend = BackendConfig(
            name="app_backend",
            path_prefix="/",
            app_name="app",
            servers=[ServerConfig(name="server1", host="127.0.0.1", port=backend_port)],
            timeout_http_keep_alive_s=58,
        )

        api = HAProxyApi(
            cfg=config,
            backend_configs={backend.name: backend},
            config_file_path=config_file_path,
        )

        haproxy_api_cleanup(api)

        try:
            await api.start()

            # Ensure HAProxy is up (stats endpoint reachable)
            wait_for_condition(
                lambda: check_haproxy_ready(config.stats_port),
                timeout=10,
                retry_interval_ms=100,
            )

            # Route exists -> expect 200
            r = requests.get("http://127.0.0.1:8000/fast", timeout=5)
            assert r.status_code == 200

            # Remove backend (no targets for /app) and reload
            api.set_backend_configs({})
            await api.reload()

            # After removal, route should fall back to default backend -> 404
            def get_status():
                resp = requests.get("http://127.0.0.1:8000/fast", timeout=5)
                return resp.status_code

            # Allow a brief window for reload to take effect
            wait_for_condition(
                lambda: get_status() == 404, timeout=5, retry_interval_ms=100
            )

        finally:
            try:
                await api.stop()
            except Exception:
                pass

            try:
                backend_server.should_exit = True
                backend_thread.join(timeout=5)
            except Exception:
                pass


@pytest.mark.asyncio
async def test_routes_endpoint_returns_backends_and_respects_health(
    haproxy_api_cleanup,
):
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        # Start two backend servers; health endpoint exists at '/-/healthz'.
        backend_port1 = 9910
        backend_port2 = 9911
        backend_server1, backend_thread1 = create_test_backend_server(backend_port1)
        backend_server2, backend_thread2 = create_test_backend_server(backend_port2)

        # Configure HAProxy with two prefixed backends
        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8013,
                keep_alive_timeout_s=58,
            ),
            stats_port=8413,
            socket_path=socket_path,
        )

        backend_api = BackendConfig(
            name="api_backend",
            path_prefix="/api",
            app_name="api_app",
            servers=[
                ServerConfig(name="server1", host="127.0.0.1", port=backend_port1)
            ],
            timeout_http_keep_alive_s=58,
        )
        backend_web = BackendConfig(
            name="web_backend",
            path_prefix="/web",
            app_name="web_app",
            servers=[
                ServerConfig(name="server2", host="127.0.0.1", port=backend_port2)
            ],
            timeout_http_keep_alive_s=58,
        )

        api = HAProxyApi(
            cfg=config,
            backend_configs={
                backend_api.name: backend_api,
                backend_web.name: backend_web,
            },
            config_file_path=config_file_path,
        )

        haproxy_api_cleanup(api)

        try:
            await api.start()

            # Wait for HAProxy to be ready
            wait_for_condition(
                lambda: check_haproxy_ready(config.stats_port),
                timeout=10,
                retry_interval_ms=100,
            )

            # Helper to get fresh routes response (avoids connection reuse)
            def get_routes():
                with requests.Session() as session:
                    return session.get("http://127.0.0.1:8013/-/routes", timeout=1)

            # Initial state: no routes
            r = requests.get("http://127.0.0.1:8013/-/routes", timeout=5)
            assert r.status_code == 503
            assert r.headers.get("content-type", "").startswith("text/plain")
            assert r.text == "Route table is not populated yet."

            # Set has_received_routes but not has_received_servers -> should show "No replicas available"
            api.cfg.has_received_routes = True
            api.cfg.has_received_servers = False
            await api.reload()
            get_routes().text == "No replicas are available yet.",
            r = get_routes()
            assert r.status_code == 503
            assert r.headers.get("content-type", "").startswith("text/plain")

            # Set both flags -> should show routes JSON
            api.cfg.has_received_routes = True
            api.cfg.has_received_servers = True
            await api.reload()

            # Reload is not synchronous, so we need to wait for the config to be applied
            def check_json_routes():
                r = get_routes()
                return r.status_code == 200 and r.headers.get(
                    "content-type", ""
                ).startswith("application/json")

            wait_for_condition(check_json_routes, timeout=5, retry_interval_ms=50)
            r = get_routes()
            data = r.json()
            assert data == {"/api": "api_app", "/web": "web_app"}

            # Disable (simulate draining/unhealthy) -> wait for healthz to flip, then routes 503
            await api.disable()

            def health_is(code: int):
                resp = requests.get("http://127.0.0.1:8013/-/healthz", timeout=5)
                return resp.status_code == code

            wait_for_condition(health_is, timeout=5, retry_interval_ms=100, code=503)
            r = requests.get("http://127.0.0.1:8013/-/routes", timeout=5)
            assert r.status_code == 503
            assert r.headers.get("content-type", "").startswith("text/plain")
            assert r.text == "This node is being drained."

            # Re-enable -> wait for healthz to flip back, then routes 200
            await api.enable()
            wait_for_condition(health_is, timeout=5, retry_interval_ms=100, code=200)
            r = requests.get("http://127.0.0.1:8013/-/routes", timeout=5)
            assert r.status_code == 200

        finally:
            try:
                await api.stop()
            except Exception:
                pass


@pytest.mark.asyncio
async def test_routes_endpoint_no_routes(haproxy_api_cleanup):
    """When no backends are configured, /-/routes should return {} and respect health gating."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8014,
                keep_alive_timeout_s=58,
            ),
            stats_port=8414,
            socket_path=socket_path,
        )

        api = HAProxyApi(
            cfg=config,
            backend_configs={},
            config_file_path=config_file_path,
        )

        haproxy_api_cleanup(api)

        try:
            await api.start()

            # Wait for HAProxy to be ready
            wait_for_condition(
                lambda: check_haproxy_ready(config.stats_port),
                timeout=10,
                retry_interval_ms=100,
            )

            # Healthy -> expect 200 and empty JSON
            r = requests.get(
                f"http://127.0.0.1:{config.frontend_port}/-/routes", timeout=5
            )
            assert r.status_code == 503
            assert r.headers.get("content-type", "").startswith("text/plain")
            assert r.text == "Route table is not populated yet."

            # Disable -> wait for healthz to flip, then expect 503 with draining message
            await api.disable()

            def health_is(code: int):
                resp = requests.get(
                    f"http://127.0.0.1:{config.frontend_port}/-/healthz", timeout=5
                )
                return resp.status_code == code

            wait_for_condition(health_is, timeout=5, retry_interval_ms=100, code=503)

            # Wait for routes endpoint to also return draining message (graceful reload might take a moment)
            def routes_is_draining():
                try:
                    resp = requests.get(
                        f"http://127.0.0.1:{config.frontend_port}/-/routes", timeout=5
                    )
                    return (
                        resp.status_code == 503
                        and resp.text == "This node is being drained."
                    )
                except Exception:
                    return False

            wait_for_condition(routes_is_draining, timeout=5, retry_interval_ms=100)

            r = requests.get(
                f"http://127.0.0.1:{config.frontend_port}/-/routes", timeout=5
            )
            assert r.status_code == 503
            assert r.headers.get("content-type", "").startswith("text/plain")
            assert r.text == "This node is being drained."

            # Re-enable -> wait for healthz back to 200, then routes 200
            await api.enable()
            wait_for_condition(health_is, timeout=5, retry_interval_ms=100, code=503)

            def routes_is_healthy():
                try:
                    r = requests.get(
                        f"http://127.0.0.1:{config.frontend_port}/-/routes", timeout=5
                    )
                    return (
                        r.status_code == 503
                        and r.text == "Route table is not populated yet."
                    )
                except Exception:
                    return False

            wait_for_condition(routes_is_healthy, timeout=5, retry_interval_ms=100)
        finally:
            try:
                await api.stop()
            except Exception:
                pass


@pytest.mark.asyncio
async def test_404_error_message(haproxy_api_cleanup):
    """Test that HAProxy returns the correct 404 error message for non-existent paths."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        # Create a backend that serves /api
        backend = BackendConfig(
            name="api_backend",
            path_prefix="/api",
            servers=[],  # No servers, but we're testing the 404 path anyway
        )

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
            ),
            stats_port=8404,
            socket_path=socket_path,
        )

        api = HAProxyApi(
            cfg=config,
            backend_configs={"api_backend": backend},
            config_file_path=config_file_path,
        )

        await api.start()
        haproxy_api_cleanup(api)

        # Verify HAProxy is running
        assert api._is_running(), "HAProxy should be running"

        # Wait for HAProxy to be ready
        wait_for_condition(
            lambda: check_haproxy_ready(config.stats_port),
            timeout=10,
            retry_interval_ms=500,
        )

        # Request a non-existent path and verify the error message
        response = requests.get(
            f"http://127.0.0.1:{config.frontend_port}/nonexistent",
            timeout=5,
        )

        assert response.status_code == 404, "Should return 404 for non-existent path"
        assert (
            "Path '/nonexistent' not found" in response.text
        ), f"Error message should contain path. Got: {response.text}"
        assert (
            "Ping http://.../-/routes for available routes" in response.text
        ), f"Error message should contain routes hint. Got: {response.text}"


@pytest.mark.asyncio
async def test_start_with_tcp_nodelay(haproxy_api_cleanup):
    """Test that HAProxy starts successfully with tcp_nodelay enabled."""
    with tempfile.TemporaryDirectory() as temp_dir:
        config_file_path = os.path.join(temp_dir, "haproxy.cfg")
        socket_path = os.path.join(temp_dir, "admin.sock")

        config = HAProxyConfig(
            http_options=HTTPOptions(
                host="127.0.0.1",
                port=8000,
                keep_alive_timeout_s=58,
            ),
            stats_port=8404,
            pass_health_checks=True,
            socket_path=socket_path,
            has_received_routes=True,
            has_received_servers=True,
            tcp_nodelay=True,
        )

        backend = BackendConfig(
            name="test_backend",
            path_prefix="/",
            app_name="test_app",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )

        api = HAProxyApi(
            cfg=config,
            backend_configs={"test_backend": backend},
            config_file_path=config_file_path,
        )

        haproxy_api_cleanup(api)

        await api.start()

        assert api._proc is not None, "HAProxy process should exist"
        assert api._is_running(), "HAProxy should be running"

        # Verify config file contains the tcp_nodelay directive
        with open(config_file_path, "r") as f:
            config_content = f.read()
            assert (
                "option http-no-delay" in config_content
            ), "Config should contain 'option http-no-delay' when tcp_nodelay=True"

        await api.stop()


@pytest.mark.asyncio
async def test_std_streams_redirected_to_files(haproxy_api_cleanup):
    """Both HAProxy stdout and stderr must be files (not PIPEs) so a
    full 64KB kernel pipe buffer can never block admin-socket threads
    under load. Each spawn gets its own files so a reload doesn't lose
    the prior worker's diagnostics.
    """
    with tempfile.TemporaryDirectory() as temp_dir:
        config = HAProxyConfig(
            http_options=HTTPOptions(host="127.0.0.1", port=8000),
            stats_port=8404,
            pass_health_checks=True,
            socket_path=os.path.join(temp_dir, "admin.sock"),
            has_received_routes=True,
            has_received_servers=True,
            reload_id=f"initial-{int(time.time() * 1000)}",
        )
        backend = BackendConfig(
            name="test_backend",
            path_prefix="/",
            app_name="test_app",
            servers=[ServerConfig(name="server", host="127.0.0.1", port=9999)],
        )
        api = HAProxyApi(
            cfg=config,
            backend_configs={"test_backend": backend},
            config_file_path=os.path.join(temp_dir, "haproxy.cfg"),
        )
        haproxy_api_cleanup(api)

        await api.start()
        first_stderr = api._proc._stderr_path
        first_stdout = api._proc._stdout_path
        # No pipes — both streams went to files.
        assert api._proc.stderr is None
        assert api._proc.stdout is None
        # HAProxy's -db startup banner landed on stderr.
        assert os.path.getsize(first_stderr) > 0
        # stdout file exists even if it stays empty by default.
        assert os.path.exists(first_stdout)

        # Reload must open new files so the prior worker's logs survive.
        config.reload_id = f"reload-{int(time.time() * 1000)}"
        await api._graceful_reload()
        assert api._proc.stderr is None
        assert api._proc.stdout is None
        assert api._proc._stderr_path != first_stderr
        assert api._proc._stdout_path != first_stdout
        assert os.path.exists(first_stderr)
        assert os.path.exists(first_stdout)

        await api.stop()


def _bare_haproxy_manager():
    """An uninitialized HAProxyManager for unit-testing its methods.

    HAProxyManager is an ``@ray.remote`` actor, so the imported name is an
    ActorClass, not a plain type. Reach the underlying Python class via
    ``__ray_metadata__.modified_class`` and instantiate it with ``__new__``
    so ``__init__`` (actor base class + event loop) is skipped.
    """
    cls = HAProxyManager.__ray_metadata__.modified_class
    return cls.__new__(cls)


@pytest.mark.asyncio
async def test_shutdown_cancels_pending_coalesced_reload(tmp_path, monkeypatch):
    manager = _bare_haproxy_manager()
    manager._node_id = "node"
    manager.event_loop = asyncio.get_running_loop()
    manager._haproxy = _make_api(tmp_path, {})
    manager._exporter_server = None
    manager._metrics_collector = None
    manager._coalesce_task = None
    manager._coalesce_armed_at = None
    manager._update_haproxy_backends = mock.AsyncMock()
    sleeping = asyncio.Event()

    async def wait_for_window(_):
        sleeping.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(haproxy, "RAY_SERVE_HAPROXY_BROADCAST_COALESCE_S", 1)
    monkeypatch.setattr(asyncio, "sleep", wait_for_window)
    manager.update_fallback_targets({})
    task = manager._coalesce_task
    try:
        await asyncio.wait_for(sleeping.wait(), timeout=5)
        await manager.shutdown()
        assert task.cancelled()
        # A late long-poll broadcast must not re-arm the timer.
        manager.update_fallback_targets({})
        assert manager._coalesce_task is None
        assert not manager._update_pending
        assert manager._coalesce_armed_at is None
        manager._update_haproxy_backends.assert_not_awaited()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


@pytest.mark.parametrize(
    "applied_version",
    [
        RoutingConfigVersion(generation=1, sequence=2),
        RoutingConfigVersion(generation=2, sequence=1),
    ],
    ids=["same-generation", "controller-restart"],
)
@pytest.mark.asyncio
async def test_serving_waits_for_expected_routing_config_version(
    monkeypatch, applied_version
):
    manager = _bare_haproxy_manager()
    manager._received_target_groups_broadcast = True
    manager._draining_start_time = None
    manager._grpc_options = mock.Mock(port=0, grpc_servicer_functions=[])
    manager._http_fallback_target = None
    manager._grpc_fallback_target = None

    app_target = Target(
        ip="127.0.0.1", port=8001, instance_id="node", name="app-replica"
    )
    target_group = TargetGroup(
        targets=[app_target],
        route_prefix="/",
        protocol=RequestProtocol.HTTP,
        app_name="app",
    )
    manager._applied_target_groups = [target_group]
    manager._applied_target_groups_version = RoutingConfigVersion(
        generation=1, sequence=1
    )

    backend_name = manager._generate_backend_name(target_group)
    server_name = manager._generate_server_name(app_target)
    manager._haproxy = mock.Mock()
    manager._haproxy.get_all_stats = mock.AsyncMock(
        return_value={backend_name: {server_name: mock.Mock(is_up=True)}}
    )

    sleep_calls = 0

    async def apply_expected_version_after_sleep(_):
        nonlocal sleep_calls
        sleep_calls += 1
        manager._applied_target_groups_version = applied_version

    monkeypatch.setattr(asyncio, "sleep", apply_expected_version_after_sleep)

    await manager.serving(
        expected_routing_config_version=RoutingConfigVersion(generation=1, sequence=2)
    )
    assert sleep_calls == 1


@pytest.mark.asyncio
async def test_serving_waits_for_update_received_during_reload(monkeypatch):
    monkeypatch.setattr(haproxy, "RAY_SERVE_HAPROXY_BROADCAST_COALESCE_S", 0)

    manager = _bare_haproxy_manager()
    manager.event_loop = asyncio.get_running_loop()
    manager._target_groups = []
    manager._target_groups_version = None
    manager._received_target_groups_broadcast = False
    manager._applied_target_groups = None
    manager._applied_target_groups_version = None
    manager._draining_start_time = None
    manager._grpc_options = mock.Mock(port=0, grpc_servicer_functions=[])
    manager._http_fallback_target = None
    manager._grpc_fallback_target = None
    manager._haproxy_start_task = asyncio.create_task(asyncio.sleep(0))
    manager._update_pending = False
    manager._coalesce_task = None
    manager._coalesce_armed_at = None
    manager._haproxy_update_latency = mock.Mock()

    reload_started = [asyncio.Event(), asyncio.Event()]
    finish_reload = [asyncio.Event(), asyncio.Event()]
    reload_count = 0

    async def reload_haproxy():
        nonlocal reload_count
        reload_index = reload_count
        reload_count += 1
        reload_started[reload_index].set()
        await finish_reload[reload_index].wait()

    manager._haproxy = mock.Mock(stopping=False)
    manager._haproxy.reload = mock.AsyncMock(side_effect=reload_haproxy)
    manager._haproxy.get_all_stats = mock.AsyncMock(return_value={})

    version_a = RoutingConfigVersion(generation=1, sequence=1)
    version_b = RoutingConfigVersion(generation=1, sequence=2)
    manager.update_target_groups(
        RoutingConfigSnapshot(target_groups=[], version=version_a)
    )
    await asyncio.wait_for(reload_started[0].wait(), timeout=5)

    manager.update_target_groups(
        RoutingConfigSnapshot(target_groups=[], version=version_b)
    )
    serving_task = asyncio.create_task(
        manager.serving(expected_routing_config_version=version_b)
    )
    await asyncio.sleep(0)
    assert not serving_task.done()

    finish_reload[0].set()
    await asyncio.wait_for(reload_started[1].wait(), timeout=5)
    assert manager._applied_target_groups_version == version_a
    assert not serving_task.done()

    finish_reload[1].set()
    await asyncio.wait_for(manager._coalesce_task, timeout=5)
    await asyncio.wait_for(serving_task, timeout=5)
    assert manager._applied_target_groups_version == version_b


@pytest.mark.asyncio
async def test_applied_target_groups_advance_only_after_reload():
    manager = _bare_haproxy_manager()
    target_groups = [
        TargetGroup(
            targets=[],
            route_prefix="/",
            protocol=RequestProtocol.HTTP,
            app_name="app",
        )
    ]
    version = RoutingConfigVersion(generation=1, sequence=1)
    manager._target_groups = target_groups
    manager._target_groups_version = version
    manager._applied_target_groups = []
    manager._applied_target_groups_version = None
    manager._http_fallback_target = None
    manager._grpc_fallback_target = None
    manager._haproxy = mock.Mock(stopping=False)
    manager._reload_haproxy = mock.AsyncMock()

    await manager._update_haproxy_backends()

    manager._reload_haproxy.assert_awaited_once()
    assert manager._applied_target_groups is target_groups
    assert manager._applied_target_groups_version == version

    manager._target_groups = []
    manager._target_groups_version = RoutingConfigVersion(generation=1, sequence=2)
    manager._reload_haproxy = mock.AsyncMock(side_effect=RuntimeError("reload failed"))

    with pytest.raises(RuntimeError, match="reload failed"):
        await manager._update_haproxy_backends()

    assert manager._applied_target_groups is target_groups
    assert manager._applied_target_groups_version == version


def test_update_target_groups_preserves_routing_config_version():
    manager = _bare_haproxy_manager()
    manager._schedule_haproxy_update = mock.Mock()
    target_groups = [
        TargetGroup(
            targets=[],
            route_prefix="/",
            protocol=RequestProtocol.HTTP,
            app_name="app",
        )
    ]
    version = RoutingConfigVersion(generation=1, sequence=3)

    manager.update_target_groups(
        RoutingConfigSnapshot(target_groups=target_groups, version=version)
    )

    assert manager._target_groups is target_groups
    assert manager._target_groups_version == version
    assert manager._received_target_groups_broadcast
    manager._schedule_haproxy_update.assert_called_once_with()


def test_routing_config_version_ordering():
    current = RoutingConfigVersion(generation=2, sequence=2)

    assert current.is_at_least(RoutingConfigVersion(generation=2, sequence=1))
    assert current.is_at_least(RoutingConfigVersion(generation=2, sequence=2))
    assert current.is_at_least(RoutingConfigVersion(generation=1, sequence=100))
    assert not current.is_at_least(RoutingConfigVersion(generation=3, sequence=0))


@pytest.mark.asyncio
async def test_is_drained_waits_for_old_procs():
    """is_drained() stays False while a soft-stopping old worker from a
    prior reload is still alive, even past the drain period with an idle
    current worker; it flips True once the old worker exits."""
    # Set only the two attributes is_drained() reads.
    manager = _bare_haproxy_manager()
    manager._draining_start_time = time.time() - PROXY_MIN_DRAINING_PERIOD_S - 1

    manager._haproxy = mock.Mock()
    manager._haproxy.get_haproxy_stats = mock.AsyncMock(
        return_value=mock.Mock(is_system_idle=True)
    )

    # Old worker still serving -> not drained despite idle current worker.
    manager._haproxy.has_alive_old_procs = mock.Mock(return_value=True)
    assert await manager.is_drained() is False

    # Old worker has exited -> drained.
    manager._haproxy.has_alive_old_procs = mock.Mock(return_value=False)
    assert await manager.is_drained() is True


def test_soft_stop_old_procs_signals_live_workers():
    """_soft_stop_old_procs re-delivers SIGUSR1 to our live displaced workers,
    healing a worker whose `-sf` signal was lost, and skips exited procs and a
    pid that is no longer one of ours (recycled)."""
    api = HAProxyApi.__new__(HAProxyApi)

    alive_ours = mock.Mock(pid=111, returncode=None)
    exited = mock.Mock(pid=222, returncode=0)
    alive_recycled = mock.Mock(pid=333, returncode=None)
    api._old_procs = [alive_ours, exited, alive_recycled]
    api._retired_logs = collections.deque()
    api._max_retained_logs = 10

    # 333's pid was recycled onto an unrelated process.
    api._is_our_haproxy = lambda pid: pid != 333

    with mock.patch("ray.serve._private.haproxy.os.kill") as mock_kill:
        api._soft_stop_old_procs()

    # Only the live worker that is still ours is signaled; the exited one is
    # pruned and the recycled pid is left alone.
    mock_kill.assert_called_once_with(111, signal.SIGUSR1)


@pytest.mark.asyncio
async def test_is_drained_false_before_min_period():
    """is_drained() is False until PROXY_MIN_DRAINING_PERIOD_S has elapsed,
    regardless of old-proc / idle state."""
    manager = _bare_haproxy_manager()
    manager._draining_start_time = time.time()  # just started draining
    manager._haproxy = mock.Mock()
    manager._haproxy.has_alive_old_procs = mock.Mock(return_value=False)
    manager._haproxy.get_haproxy_stats = mock.AsyncMock(
        return_value=mock.Mock(is_system_idle=True)
    )

    assert await manager.is_drained() is False


@pytest.mark.asyncio
async def test_failed_spawn_retires_log_files(monkeypatch):
    """A spawn that fails startup must not orphan its std-stream log files —
    they should be retired into the bounded ring like an exited worker's."""

    class _FakeProc:
        def __init__(self):
            self.returncode = None
            self.pid = 4321

        def kill(self):
            self.returncode = -9

        async def wait(self):
            return self.returncode

    async def _fake_exec(*args, **kwargs):
        return _FakeProc()

    with tempfile.TemporaryDirectory() as temp_dir:
        api = HAProxyApi(
            cfg=HAProxyConfig(socket_path=os.path.join(temp_dir, "admin.sock")),
            config_file_path=os.path.join(temp_dir, "haproxy.cfg"),
        )

        monkeypatch.setattr(
            "ray.serve._private.haproxy.get_haproxy_binary", lambda: "haproxy"
        )
        monkeypatch.setattr(asyncio, "create_subprocess_exec", _fake_exec)

        async def _boom(proc, timeout_s=5):
            raise RuntimeError("startup failed")

        monkeypatch.setattr(api, "_wait_for_hap_availability", _boom)

        with pytest.raises(RuntimeError, match="startup failed"):
            await api._start_and_wait_for_haproxy()

        # The failed spawn's files were created then retired into the ring,
        # not left orphaned on disk.
        assert len(api._retired_logs) == 1
        stdout_path, stderr_path = api._retired_logs[0]
        assert stdout_path.endswith(".stdout.log")
        assert stderr_path.endswith(".stderr.log")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "metrics_enabled,router_metrics_enabled",
    [(False, False), (True, False), (True, True)],
)
async def test_ingress_router_fallback_uses_primary_backend(
    haproxy_api_cleanup, tmp_path, metrics_enabled, router_metrics_enabled
):
    """Router failures use primary replicas even when the head proxy is healthy."""
    release = threading.Event()
    router_failed = threading.Event()
    servers, threads, targets = [], [], []
    for replica_id in ("a", "b"):
        app = FastAPI()

        @app.get("/-/healthz")
        async def health():
            return {}

        @app.post("/predict")
        async def predict(request: Request, replica_id=replica_id):
            if (await request.json()).get("hold"):

                async def stream():
                    yield b"started\n"
                    while not release.is_set():
                        await asyncio.sleep(0.01)
                    yield b"done\n"

                return StreamingResponse(stream(), headers={"x-replica-id": replica_id})
            return Response(replica_id)

        port = find_free_port()
        server, thread = _serve_fastapi_app(app, port, _healthz_ready(port))
        servers.append(server)
        threads.append(thread)
        targets.append(
            ServerConfig(
                name=replica_id, host="127.0.0.1", port=port, replica_id=replica_id
            )
        )

    app = FastAPI()

    @app.get("/-/healthz")
    async def router_health():
        return {}

    @app.post("/internal/route")
    async def route():
        if router_failed.is_set():
            return Response(status_code=503)
        # Choose b, not the backend's first/default server. This verifies that
        # a successful router decision survives the fallback-enabled path.
        return {"replica_id": "b"}

    port = find_free_port()
    server, thread = _serve_fastapi_app(app, port, _healthz_ready(port))
    servers.append(server)
    threads.append(thread)
    fallback_app = FastAPI()

    @fallback_app.get("/-/healthz")
    async def fallback_health():
        return {}

    @fallback_app.post("/predict")
    async def fallback_predict():
        return Response("fallback")

    fallback_port = find_free_port()
    fallback_server, fallback_thread = _serve_fastapi_app(
        fallback_app, fallback_port, _healthz_ready(fallback_port)
    )
    servers.append(fallback_server)
    threads.append(fallback_thread)
    backend = BackendConfig(
        name="llm",
        path_prefix="/",
        servers=targets,
        ingress_request_router_servers=[
            ServerConfig(name="router", host="127.0.0.1", port=port)
        ],
        fallback_server=ServerConfig(
            name="fallback", host="127.0.0.1", port=fallback_port
        ),
        ingress_router_fallback=True,
    )
    http_port, stats_port = find_free_port(), find_free_port()
    try:
        api = await _start_router_haproxy(
            str(tmp_path),
            http_port,
            stats_port,
            {"llm": backend},
            haproxy_api_cleanup,
            metrics_enabled=metrics_enabled,
            ingress_request_router_metrics_enabled=router_metrics_enabled,
        )
        assert api.cfg.balance_algorithm == "leastconn"
        config = (tmp_path / "haproxy.cfg").read_text()
        lua = (tmp_path / "ingress_request_router.lua").read_text()
        primary_backend = config.split("\nbackend llm\n", 1)[1].split(
            "\nbackend llm-via-ingress-request-router\n", 1
        )[0]
        assert "balance random(1)" in primary_backend
        assert (
            "balance random(1)"
            in config.split("\nbackend llm-via-ingress-request-router\n", 1)[1]
        )
        assert ("log-format-sd" in config) == metrics_enabled
        assert ("fallback=%" in config) == router_metrics_enabled
        assert ("_metrics_t0" in lua) == router_metrics_enabled
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{http_port}", timeout=10
        ) as client:
            async with client.stream(
                "POST", "/predict", json={"hold": True}
            ) as response:
                assert response.status_code == 200
                assert response.headers["x-replica-id"] == "b"
                router_failed.set()
                # Router failures randomly select a healthy primary replica.
                for _ in range(10):
                    result = await client.post("/predict", json={})
                    assert result.status_code == 200
                    assert result.text in {"a", "b"}
                stats_csv = requests.get(
                    f"http://127.0.0.1:{stats_port}/stats;csv", timeout=5
                ).text
                assert _backend_stot(stats_csv, "llm") >= 10, stats_csv
                assert (
                    _backend_stot(stats_csv, "llm-via-ingress-request-router") >= 1
                ), stats_csv
                release.set()
                assert await response.aread() == b"started\ndone\n"
    finally:
        release.set()
        _shutdown_fake_servers(servers, threads)


@pytest.fixture(scope="module")
def metrics_port():
    port = find_free_port()
    ray.init(
        num_cpus=1,
        include_dashboard=False,
        _metrics_export_port=port,
        _system_config={"metrics_report_interval_ms": 100},
    )
    yield port
    ray.shutdown()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure,reason,router_status",
    [
        ("4xx", "router_non_200_4xx", 400),
        ("5xx", "router_non_200_5xx", 503),
        ("timeout", "router_unreachable", None),
        ("unreachable", "router_unreachable", None),
        ("no_routers", "router_unavailable", None),
        ("malformed", "unparseable_replica_id", 200),
        ("unknown", "unknown_replica_id", 200),
    ],
)
async def test_ingress_router_fallback(
    failure,
    reason,
    router_status,
    metrics_port,
    tmp_path,
    monkeypatch,
    caplog,
):
    # Short test deadline; the production router request timeout remains unchanged.
    monkeypatch.setattr(
        haproxy, "RAY_SERVE_HAPROXY_INGRESS_REQUEST_ROUTER_TIMEOUT_S", 1
    )
    monkeypatch.setattr(haproxy, "RAY_SERVE_INGRESS_REQUEST_ROUTER_FORWARD_BODY", True)
    # Capture at the Serve logger once, independent of Ray/root propagation.
    monkeypatch.setattr(logging.getLogger("ray.serve"), "handlers", [caplog.handler])
    monkeypatch.setattr(logging.getLogger("ray.serve"), "propagate", False)
    servers, threads, targets = [], [], []
    for replica_id in ("a", "b"):
        port = find_free_port()
        server, thread = _create_replica_server(port, replica_id)
        servers.append(server)
        threads.append(thread)
        targets.append(
            ServerConfig(
                name=replica_id, host="127.0.0.1", port=port, replica_id=replica_id
            )
        )

    router_app = FastAPI()
    state = {"failure": failure}

    @router_app.get("/-/healthz")
    async def router_health():
        return {}

    @router_app.post("/internal/route")
    async def route():
        mode = state["failure"]
        if mode == "4xx":
            return Response(status_code=400)
        if mode == "5xx":
            return Response(status_code=503)
        if mode == "timeout":
            await asyncio.sleep(2)
        if mode == "malformed":
            return Response("not a routing response")
        return {"replica_id": "absent" if mode == "unknown" else "a"}

    router_port = find_free_port()
    server, thread = _serve_fastapi_app(
        router_app, router_port, _healthz_ready(router_port)
    )
    servers.append(server)
    threads.append(thread)
    router = ServerConfig(name="router", host="127.0.0.1", port=router_port)
    backend = BackendConfig(
        name=f"llm-{failure}",
        app_name=f"llm-{failure}",
        path_prefix="/",
        servers=targets,
        ingress_router_fallback=True,
        ingress_request_router_servers=[]
        if failure == "no_routers"
        else [
            ServerConfig(name="down", host="127.0.0.1", port=find_free_port())
            if failure == "unreachable"
            else router
        ],
    )
    http_port, stats_port = find_free_port(), find_free_port()
    cfg = HAProxyConfig(
        http_options=HTTPOptions(host="127.0.0.1", port=http_port),
        stats_port=stats_port,
        socket_path=str(tmp_path / "admin.sock"),
        server_state_base=str(tmp_path),
        server_state_file=str(tmp_path / "server-state"),
        metrics_socket_path=str(tmp_path / "metrics.sock"),
        metrics_enabled=True,
        ingress_request_router_metrics_enabled=True,
        has_received_routes=True,
        has_received_servers=True,
        http_health_check_path="/-/healthz",
        health_check_inter="100ms",
        health_check_rise=1,
    )
    api = HAProxyApi(
        cfg=cfg,
        backend_configs={backend.name: backend},
        config_file_path=str(tmp_path / "haproxy.cfg"),
    )
    collector = HAProxyMetricsCollector(api, "test-node")
    await collector.bind_and_attach(cfg.metrics_socket_path)
    try:
        await api.start()
        await async_wait_for_condition(lambda: check_haproxy_ready(stats_port))
        await async_wait_for_condition(
            lambda: requests.get(
                f"http://127.0.0.1:{http_port}/-/healthz", timeout=2
            ).status_code
            == 200
        )
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{http_port}", timeout=10
        ) as client:

            async def send_request(i):
                request_id = f"{failure}-{i}"
                body = json.dumps({"prompt": f"hello {i}"})
                response = await client.post(
                    "/predict",
                    content=body,
                    headers={
                        "x-request-id": request_id,
                        "x-serve-router-kv-token-key": "untrusted",
                    },
                )
                assert response.status_code == 200, response.text
                assert (
                    response.json()["body_sha256"]
                    == hashlib.sha256(body.encode()).hexdigest()
                )
                assert response.headers["x-received-request-id"] == request_id
                assert "echo-x-serve-router-kv-token-key" not in response.headers
                assert response.headers["x-replica-id"] in {"a", "b"}

            await asyncio.gather(*(send_request(i) for i in range(12)))

            def check_metrics():
                metrics = fetch_prometheus_metrics([f"127.0.0.1:{metrics_port}"])
                samples = metrics.get(
                    "ray_serve_haproxy_ingress_router_fallbacks_total", []
                )
                samples = [
                    s
                    for s in samples
                    if s.labels.get("application") == backend.app_name
                ]
                assert sum(s.value for s in samples) == 12
                assert {s.labels["reason"] for s in samples} == {reason}
                return True

            await async_wait_for_condition(check_metrics, timeout=30)
            warnings = [
                record.getMessage()
                for record in caplog.records
                if "Routing fell back after ingress router failure"
                in record.getMessage()
                and backend.app_name in record.getMessage()
            ]
            # All 12 fallbacks are counted, while repeated warnings are limited.
            assert len(warnings) == 1
            assert f"reason={reason}" in warnings[0]
            assert f"router_status={router_status}" in warnings[0]
            assert "Check ingress router logs" in warnings[0]

            # Restore the ingress router, retaining the same app and proxy.
            state["failure"] = None
            if failure in {"no_routers", "unreachable"}:
                backend.ingress_request_router_servers = [router]
                api.set_backend_configs({backend.name: backend})
                await api.reload()
            # Existing keep-alive connections may still use the draining worker's
            # old Lua state. A new connection exercises the reloaded router pool.
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{http_port}", timeout=10
            ) as recovered_client:
                response = await recovered_client.post(
                    "/predict",
                    json={"prompt": "recovered"},
                    headers={"x-request-id": "recovered"},
                )
                assert response.status_code == 200
                assert response.headers["x-replica-id"] == "a"

            def check_recovery_metrics():
                samples = fetch_prometheus_metrics([f"127.0.0.1:{metrics_port}"]).get(
                    "ray_serve_haproxy_ingress_router_requests_total", []
                )
                assert (
                    sum(
                        s.value
                        for s in samples
                        if s.labels.get("application") == backend.app_name
                    )
                    == 13
                )
                return check_metrics()  # Still exactly 12 fallbacks.

            await async_wait_for_condition(check_recovery_metrics, timeout=30)
    finally:
        await api.stop()
        collector.close()
        _shutdown_fake_servers(tuple(servers), tuple(threads))


def test_ingress_router_fallback_yaml(ray_shutdown):
    ray.init(num_cpus=1, include_dashboard=False)
    config_path = os.path.join(
        os.path.dirname(__file__), "test_config_files", "ingress_router_fallback.yaml"
    )
    with open(config_path) as f:
        config = yaml.safe_load(f)
    config = ServeDeploySchema.model_validate(config)
    serve.start()
    _get_global_client().deploy_apps(config, _blocking=True)
    router = serve.get_deployment_handle("Router", app_name="app")

    def router_ready():
        # App readiness can precede HAProxy's router membership update.
        requests.post("http://127.0.0.1:8000/", json={}, timeout=10)
        return router.get_num_requests.remote().result(timeout_s=10) > 0

    wait_for_condition(router_ready)
    # The router returns 503, so HAProxy falls back to a healthy serving replica.
    for i in range(8):
        response = requests.post(
            "http://127.0.0.1:8000/", json={"request": i}, timeout=10
        )
        assert response.status_code == 200
        assert response.json() == {"request": i}


if __name__ == "__main__":
    sys.exit(pytest.main(["-v", "-s", __file__]))
