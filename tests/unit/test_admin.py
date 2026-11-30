import asyncio
import json
from collections import Counter
from types import SimpleNamespace

import pytest

from proxy.admin import AdminServer
from proxy.classify.classifier import Classifier
from proxy.config import Settings
from proxy.metrics import Metrics
from proxy.telemetry.telemetry import Telemetry


@pytest.fixture
async def admin():
    settings = Settings()
    metrics = Metrics()
    runtime = SimpleNamespace(
        settings=settings, routed=False, tracker=None, classifier=Classifier(),
        telemetry=Telemetry(settings, metrics, sink=None), pools={}, served=Counter(a=3),
        inflight={},
    )
    metrics.attach(runtime)
    metrics.client_connected()
    server = AdminServer(runtime, "127.0.0.1", 0)
    await server.start()
    yield server
    await server.stop()


async def http(server, raw: bytes) -> tuple[str, dict, bytes]:
    r, w = await asyncio.open_connection("127.0.0.1", server.port)
    w.write(raw)
    await w.drain()
    data = await asyncio.wait_for(r.read(), 5)
    w.close()
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode().split("\r\n")
    headers = dict(line.split(": ", 1) for line in lines[1:])
    return lines[0], headers, body


async def get(server, path):
    return await http(server, f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())


async def test_healthz(admin):
    status, _, body = await get(admin, "/healthz")
    assert status == "HTTP/1.1 200 OK" and body == b"ok\n"


async def test_metrics_endpoint_serves_prometheus_text(admin):
    status, headers, body = await get(admin, "/metrics")
    assert status == "HTTP/1.1 200 OK"
    assert headers["Content-Type"].startswith("text/plain") and "version=" in headers["Content-Type"]
    assert int(headers["Content-Length"]) == len(body)
    text = body.decode()
    assert "pgpilot_uptime_seconds" in text and "pgpilot_client_connections_active 1.0" in text


async def test_stats_endpoint_is_json(admin):
    status, headers, body = await get(admin, "/stats")
    stats = json.loads(body)
    assert status == "HTTP/1.1 200 OK" and headers["Content-Type"] == "application/json"
    assert stats["mode"] == "pass-through" and stats["served"] == {"a": 3}
    assert stats["clients_active"] == 1 and stats["replicas"] == []
    assert stats["telemetry"]["events_enabled"] is False


async def test_query_string_is_ignored(admin):
    status, _, _ = await get(admin, "/healthz?x=1")
    assert status == "HTTP/1.1 200 OK"


async def test_unknown_path_is_404(admin):
    status, _, _ = await get(admin, "/nope")
    assert status == "HTTP/1.1 404 Not Found"


async def test_post_is_rejected(admin):
    status, _, _ = await http(admin, b"POST /metrics HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n")
    assert status == "HTTP/1.1 405 Method Not Allowed"


async def test_head_returns_headers_without_a_body(admin):
    status, headers, body = await http(admin, b"HEAD /healthz HTTP/1.1\r\nHost: x\r\n\r\n")
    assert status == "HTTP/1.1 200 OK" and int(headers["Content-Length"]) == 3 and body == b""


async def test_garbage_request_is_400(admin):
    status, _, _ = await http(admin, b"\r\n\r\n")
    assert status == "HTTP/1.1 400 Bad Request"


async def test_oversized_headers_are_rejected(admin):
    big = b"GET /healthz HTTP/1.1\r\n" + b"X-Pad: " + b"a" * 40_000 + b"\r\n\r\n"
    status, _, _ = await http(admin, big)
    assert status == "HTTP/1.1 431 Request Header Fields Too Large"