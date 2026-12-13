"""Typed client through in-process ASGI transports; no real process evidence."""

import asyncio

import httpx
import pytest

from fenceguard.api import create_app
from fenceguard.client import Configuration, FenceClient, new_attempt, ownership
from fenceguard.models import FenceError, Mutation

from .test_protocol import peer_response


def test_full_typed_protocol(workspace):
    apps = {19061: create_app(workspace, "coordinator"), 19062: create_app(workspace, "resource")}

    class Routed(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request):
            return await httpx.ASGITransport(app=apps[request.url.port]).handle_async_request(
                request
            )

    async def run():
        async with FenceClient(Configuration(19061, 19062), transport=Routed()) as client:
            await client.health("coordinator")
            await client.health("resource")
            status = await client.lock_status()
            attempt = new_attempt(status.boot_id)
            lease = await client.acquire(attempt)
            assert (await client.acquire(attempt)).replayed
            assert (await client.renew(ownership(attempt, lease.grant))).grant == lease.grant
            value = Mutation(
                grant=lease.grant,
                owner_token=attempt.owner_token,
                operation_id="typed-operation",
                delta=4,
            )
            receipt = (await client.mutate(value)).receipt
            assert (await client.mutate(value)).replayed
            assert await client.receipt(value.operation_id) == receipt
            assert (await client.counter_status()).value == 4
            assert (
                await client.release(ownership(attempt, lease.grant))
            ).fence == lease.grant.fence
            with pytest.raises(FenceError, match="stale_lease"):
                await client.release(ownership(attempt, lease.grant))
            with pytest.raises(FenceError, match="receipt_missing"):
                await client.receipt("absent")
        with pytest.raises(FenceError, match="client_closed"):
            await client.lock_status()

    try:
        asyncio.run(run())
    finally:
        for app in apps.values():
            app.state.store.close()


@pytest.mark.parametrize("deadline", [True, 0, 0.01, 6, float("inf"), float("nan"), "1"])
def test_bad_deadline(deadline):
    with pytest.raises(FenceError, match="invalid_deadline"):
        FenceClient(Configuration(19061, 19062), deadline=deadline)


@pytest.mark.parametrize(
    "code,status", [("lease_busy", 409), ("stale_fence", 409), ("receipt_missing", 404)]
)
def test_operation_error_binding(code, status):
    async def run():
        transport = httpx.MockTransport(lambda _: peer_response(status, {"error": code}))
        async with FenceClient(Configuration(19061, 19062), transport=transport) as client:
            with pytest.raises(FenceError, match="invalid_response"):
                await client.health("coordinator")

    asyncio.run(run())


def test_cancelled_request_closes_response():
    class Stalled(httpx.AsyncByteStream):
        closed = False

        async def __aiter__(self):
            await asyncio.sleep(10)
            yield b"{}"

        async def aclose(self):
            self.closed = True

    async def run():
        stream = Stalled()
        transport = httpx.MockTransport(lambda _: httpx.Response(200, stream=stream))
        async with FenceClient(Configuration(19061, 19062), transport=transport) as client:
            task = asyncio.create_task(client.health("coordinator"))
            await asyncio.sleep(0.01)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert stream.closed

    asyncio.run(run())
