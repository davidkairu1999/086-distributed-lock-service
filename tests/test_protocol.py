"""ASGI and mocked-peer protocol tests, explicitly not independent process evidence."""

import asyncio
import json
import socket

import httpx
import pytest
from fastapi.testclient import TestClient

from fenceguard.__main__ import listener
from fenceguard.api import BodyLimit, create_app
from fenceguard.client import Configuration, FenceClient, new_attempt
from fenceguard.models import Acquire, FenceError, Grant, canonical, decode, validate


class BytesStream(httpx.AsyncByteStream):
    def __init__(self, raw):
        self.raw = raw

    async def __aiter__(self):
        yield self.raw


def peer_response(status, value=None, *, raw=None, headers=None):
    return httpx.Response(
        status,
        stream=BytesStream(raw if raw is not None else json.dumps(value).encode()),
        headers=headers,
    )


@pytest.mark.parametrize(
    "raw",
    [
        b'{"x":1,"x":2}',
        b'{"x":NaN}',
        b'{"x":Infinity}',
        b'{"x":1e999}',
        b'{"x":"\\ud800"}',
        b"[]",
        b"{" + b'"x":{' * 15 + b"}" * 16,
        b"not-json",
        b"\xff",
        b"x" * 8193,
    ],
)
def test_strict_json(raw):
    with pytest.raises(FenceError):
        decode(raw)


@pytest.mark.parametrize("field,value", [("boot_id", "bad"), ("owner_token", 3), ("extra", 1)])
def test_strict_acquire(field, value):
    body = {"boot_id": "a" * 32, "attempt_id": "b" * 32, "owner_token": "c" * 64}
    body[field] = value
    with pytest.raises(FenceError, match="invalid_request"):
        validate(Acquire, body)


def test_http_replay_errors_and_no_secret_echo(workspace):
    with TestClient(create_app(workspace, "coordinator")) as client:
        state = client.get("/v1/lock").json()
        request = new_attempt(state["boot_id"])
        first = client.post("/v1/acquire", json=request.model_dump())
        assert first.status_code == 201
        assert client.post("/v1/acquire", json=request.model_dump()).status_code == 200
        body = {**request.model_dump(), "bad_field": request.owner_token}
        response = client.post("/v1/acquire", json=body)
        assert response.status_code == 422 and request.owner_token not in response.text
        assert client.post("/v1/acquire", content=b"x" * 8193).status_code == 413
        assert (
            client.post(
                "/v1/acquire", content=b"{}", headers={"Content-Encoding": "gzip"}
            ).status_code
            == 415
        )
        assert client.get("/health").json()["role"] == "coordinator"
        assert client.get("/docs").status_code == 404


def test_resource_http_real_transaction(workspace):
    with TestClient(create_app(workspace, "coordinator")) as coordinator:
        attempt = new_attempt(coordinator.get("/v1/lock").json()["boot_id"])
        grant = coordinator.post("/v1/acquire", json=attempt.model_dump()).json()["grant"]
    with TestClient(create_app(workspace, "resource")) as resource:
        body = {
            "grant": grant,
            "owner_token": attempt.owner_token,
            "operation_id": "test",
            "delta": 2,
        }
        result = resource.post("/v1/mutations", json=body)
        assert result.status_code == 201 and result.json()["receipt"]["value_after"] == 2
        assert resource.post("/v1/mutations", json=body).status_code == 200
        assert resource.get("/v1/receipts/test").json() == result.json()["receipt"]
        assert resource.get("/v1/receipts/missing").status_code == 404


def test_body_middleware_event_validation():
    async def run():
        sent = []

        async def app(*_):
            raise AssertionError("invalid event reached app")

        async def receive():
            return {"type": "http.request", "body": "bad"}

        async def send(event):
            sent.append(event)

        await BodyLimit(app)({"type": "http", "headers": []}, receive, send)
        assert sent[0]["status"] == 422

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["wrong-role", "oversized", "redirect", "nonfinite", "bad-error"])
def test_client_rejects_malformed_peers(mode):
    def handler(request):
        value = {
            "status": "ready",
            "role": "coordinator",
            "authority_id": "a" * 32,
            "process_id": "b" * 32,
            "pid": 123,
        }
        status = 200
        if mode == "wrong-role":
            value["role"] = "resource"
        elif mode == "oversized":
            return peer_response(200, raw=b"x" * 8193)
        elif mode == "redirect":
            return peer_response(302, {}, headers={"location": "http://example.com"})
        elif mode == "nonfinite":
            return peer_response(200, raw=b'{"pid":1e999}')
        else:
            value, status = {"error": "arbitrary-untrusted-message"}, 409
        return peer_response(status, value)

    async def run():
        async with FenceClient(
            Configuration(19061, 19062), transport=httpx.MockTransport(handler)
        ) as client:
            with pytest.raises(FenceError) as caught:
                await client.health("coordinator")
            assert caught.value.status == 502
        assert client._client is None

    asyncio.run(run())


def test_client_whole_response_deadline_closes_stream():
    class Slow(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            for _ in range(10):
                await asyncio.sleep(0.02)
                yield b" "

        async def aclose(self):
            self.closed = True

    stream = Slow()

    async def run():
        transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
        async with FenceClient(
            Configuration(19061, 19062), transport=transport, deadline=0.05
        ) as client:
            with pytest.raises(FenceError, match="endpoint_unavailable"):
                await client.health("coordinator")
        assert stream.closed

    asyncio.run(run())


def test_safe_inherited_socket_and_rejections():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        listener(sock.fileno())
        assert sock.fileno() >= 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        with pytest.raises(FenceError, match="invalid_listener"):
            listener(sock.fileno())
    with pytest.raises(FenceError):
        listener(0)


@pytest.mark.parametrize("ports", [(True, 2), (1, 1), (0, 1), (65536, 1)])
def test_port_allowlist(ports):
    with pytest.raises(FenceError):
        Configuration(*ports)


def test_model_construct_cannot_bypass_schema(coordinator):
    attempt = new_attempt(coordinator.boot_id)
    grant = coordinator.acquire(attempt)["grant"]
    grant["schema_version"] = True
    with pytest.raises(FenceError):
        validate(Grant, grant)
    assert decode(canonical({"safe": "text"}).encode()) == {"safe": "text"}
