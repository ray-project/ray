import json
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from ray.dashboard.modules.metrics.metrics_head import (
    DEFAULT_PROMETHEUS_HEADERS,
    MetricsHead,
    parse_prom_headers,
)


@pytest.mark.parametrize(
    "headers, raises_error",
    [
        (DEFAULT_PROMETHEUS_HEADERS, False),
        ('{"H1": "V1", "H2": "V2"}', False),
        ('[["H1", "V1"], ["H2", "V2"], ["H2", "V3"]]', False),
        ('{"H1": "V1", "H2": ["V1", "V2"]}', True),
        ("not_json", True),
    ],
)
def test_parse_prom_headers(headers, raises_error):
    if raises_error:
        with pytest.raises(ValueError):
            parse_prom_headers(headers)
    else:
        result = parse_prom_headers(headers)
        assert result == json.loads(headers)


@pytest.mark.parametrize(
    "host_suffix, iframe_host, expected_host",
    [
        ("", "https://public/grafana/", "https://public/grafana"),
        ("/", None, "http://internal/grafana"),
        ("//", "https://public/grafana", "https://public/grafana"),
    ],
)
async def test_grafana_health_urls(
    monkeypatch, tmp_path, host_suffix, iframe_host, expected_host
):
    monkeypatch.setenv("RAY_GRAFANA_HOST", f"http://internal/grafana{host_suffix}")
    if iframe_host is None:
        monkeypatch.delenv("RAY_GRAFANA_IFRAME_HOST", raising=False)
    else:
        monkeypatch.setenv("RAY_GRAFANA_IFRAME_HOST", iframe_host)

    head = MetricsHead(
        SimpleNamespace(session_dir=tmp_path, temp_dir=tmp_path, session_name="test")
    )
    head._http_session = MagicMock()
    grafana = head.http_session.get.return_value.__aenter__.return_value
    grafana.status = 200
    grafana.json.return_value = {"database": "ok"}

    response = await head.grafana_health(None)

    head.http_session.get.assert_called_once_with("http://internal/grafana/api/health")
    assert json.loads(response.text)["data"]["grafanaHost"] == expected_host


if __name__ == "__main__":
    sys.exit(pytest.main(["-vv", __file__]))
