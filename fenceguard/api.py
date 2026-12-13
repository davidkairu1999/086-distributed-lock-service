"""Two independent bounded loopback HTTP applications."""

import asyncio
import os
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from .coordinator import Coordinator
from .models import MAX_BYTES, Acquire, FenceError, Mutation, Ownership, decode, validate
from .resource import ProtectedCounter


class BodyLimit:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        body = bytearray()
        try:
            if any(
                key.lower() == b"content-encoding" and value.lower() != b"identity"
                for key, value in scope.get("headers", [])
            ):
                raise FenceError("encoded_request", 415)
            async with asyncio.timeout(2):
                while True:
                    event = await receive()
                    if event.get("type") == "http.disconnect":
                        return
                    if (
                        event.get("type") != "http.request"
                        or type(event.get("body", b"")) is not bytes
                        or type(event.get("more_body", False)) is not bool
                    ):
                        raise FenceError("invalid_request", 422)
                    chunk = event.get("body", b"")
                    if len(body) + len(chunk) > MAX_BYTES:
                        raise FenceError("body_too_large", 413)
                    body.extend(chunk)
                    if not event.get("more_body", False):
                        break
        except (FenceError, TimeoutError) as error:
            code, status = (
                ("upload_timeout", 408)
                if isinstance(error, TimeoutError)
                else (error.code, error.status)
            )
            return await JSONResponse({"error": code}, status_code=status)(scope, receive, send)

        async def buffered():
            return {"type": "http.request", "body": bytes(body), "more_body": False}

        await self.app(scope, buffered, send)


def create_app(workspace, role, *, store=None):
    if role not in ("coordinator", "resource"):
        raise FenceError("invalid_role", 422)
    store = store or (
        Coordinator(workspace) if role == "coordinator" else ProtectedCounter(workspace)
    )
    process_id = uuid.uuid4().hex

    @asynccontextmanager
    async def lifespan(_app):
        try:
            yield
        finally:
            store.close()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.add_middleware(BodyLimit)
    app.state.store = store

    @app.exception_handler(FenceError)
    async def rejected(_request, error):
        return JSONResponse({"error": error.code}, status_code=error.status)

    @app.exception_handler(RequestValidationError)
    async def invalid(_request, _error):
        return JSONResponse({"error": "invalid_request"}, status_code=422)

    @app.get("/health")
    async def health():
        store.status()
        return {
            "status": "ready",
            "role": role,
            "authority_id": store.authority.authority_id,
            "process_id": process_id,
            "pid": os.getpid(),
        }

    async def parsed(request, model):
        return validate(model, decode(await request.body()))

    if role == "coordinator":

        @app.get("/v1/lock")
        async def status():
            return store.status()

        @app.post("/v1/acquire")
        async def acquire(request: Request):
            result = store.acquire(await parsed(request, Acquire))
            return JSONResponse(result, status_code=200 if result["replayed"] else 201)

        @app.post("/v1/renew")
        async def renew(request: Request):
            return store.renew(await parsed(request, Ownership))

        @app.post("/v1/release")
        async def release(request: Request):
            return store.release(await parsed(request, Ownership))

    else:

        @app.get("/v1/counter")
        async def status():
            return store.status()

        @app.post("/v1/mutations")
        async def mutate(request: Request):
            result = store.mutate(await parsed(request, Mutation))
            return JSONResponse(result, status_code=200 if result["replayed"] else 201)

        @app.get("/v1/receipts/{operation_id}")
        async def receipt(operation_id: str):
            return store.receipt(operation_id)

    return app


def create_coordinator_app(workspace):
    return create_app(workspace, "coordinator")


def create_resource_app(workspace):
    return create_app(workspace, "resource")
