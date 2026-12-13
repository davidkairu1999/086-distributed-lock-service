"""Allowlisted local endpoints, total deadlines and strict response bindings."""

import asyncio
import math
import secrets
import uuid
from dataclasses import dataclass

import httpx

from .models import (
    MAX_BYTES,
    Acquire,
    CounterStatus,
    FenceError,
    Health,
    LeaseReply,
    LockStatus,
    Mutation,
    MutationReply,
    Ownership,
    Receipt,
    Released,
    canonical,
    decode,
    digest,
    operation_binding,
    token_hash,
    validate,
)
from .resource import ReceiptQuery

ERROR_STATUS = {
    **dict.fromkeys(
        [
            "lease_busy",
            "stale_boot",
            "stale_attempt",
            "attempt_conflict",
            "stale_lease",
            "stale_fence",
            "fence_owner_conflict",
            "idempotency_conflict",
        ],
        409,
    ),
    **dict.fromkeys(["storage_busy", "storage_invalid", "storage_closed", "invalid_clock"], 503),
    "capacity_exhausted": 429,
    "invalid_grant": 403,
    "receipt_missing": 404,
    "invalid_request": 422,
    "invalid_json": 422,
    "body_too_large": 413,
    "encoded_request": 415,
    "upload_timeout": 408,
}


@dataclass(frozen=True)
class Configuration:
    coordinator_port: int
    resource_port: int

    def __post_init__(self):
        ports = (self.coordinator_port, self.resource_port)
        if any(type(p) is not int or not 1 <= p <= 65535 for p in ports) or len(set(ports)) != 2:
            raise FenceError("invalid_ports", 422)

    def url(self, role):
        if role not in ("coordinator", "resource"):
            raise FenceError("invalid_role", 422)
        port = self.coordinator_port if role == "coordinator" else self.resource_port
        return f"http://127.0.0.1:{port}"


class FenceClient:
    def __init__(self, configuration, *, deadline=1.0, transport=None):
        if (
            type(deadline) not in (int, float)
            or not math.isfinite(deadline)
            or not 0.05 <= deadline <= 5
        ):
            raise FenceError("invalid_deadline", 422)
        self.configuration = configuration
        self.deadline = deadline
        self.transport = transport
        self._client = None
        self.authority_id = None

    async def __aenter__(self):
        self._client = httpx.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            transport=self.transport,
            timeout=self.deadline,
            headers={"Accept-Encoding": "identity"},
            limits=httpx.Limits(max_connections=2, max_keepalive_connections=0),
        )
        return self

    async def __aexit__(self, *_):
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _request(self, role, method, path, model, body=None, statuses=(200,)):
        if self._client is None:
            raise FenceError("client_closed", 503)
        allowed = {
            "coordinator": {"/health", "/v1/lock", "/v1/acquire", "/v1/renew", "/v1/release"},
            "resource": {"/health", "/v1/counter", "/v1/mutations"},
        }
        receipt_path = role == "resource" and path.startswith("/v1/receipts/")
        if receipt_path:
            validate(ReceiptQuery, {"operation_id": path.removeprefix("/v1/receipts/")})
        if role not in allowed or (path not in allowed[role] and not receipt_path):
            raise FenceError("endpoint_not_allowed", 422)
        raw_body = canonical(body).encode() if body is not None else None
        if raw_body is not None and len(raw_body) > MAX_BYTES:
            raise FenceError("body_too_large", 413)
        try:
            async with asyncio.timeout(self.deadline):
                async with self._client.stream(
                    method,
                    self.configuration.url(role) + path,
                    content=raw_body,
                    headers={"Content-Type": "application/json"},
                ) as response:
                    if response.headers.get("content-encoding", "identity").lower() != "identity":
                        raise FenceError("invalid_response", 502)
                    raw = bytearray()
                    async for chunk in response.aiter_raw():
                        if len(raw) + len(chunk) > MAX_BYTES:
                            raise FenceError("invalid_response", 502)
                        raw.extend(chunk)
                    try:
                        payload = decode(bytes(raw))
                        if response.status_code not in statuses:
                            code = payload.get("error")
                            if set(payload) != {"error"} or type(code) is not str:
                                raise FenceError("invalid_response", 502)
                            if ERROR_STATUS.get(code) != response.status_code:
                                raise FenceError("invalid_response", 502)
                            allowed_errors = {
                                "lease_busy": "/v1/acquire",
                                "attempt_conflict": "/v1/acquire",
                                "stale_attempt": "/v1/acquire",
                                "invalid_grant": "/v1/mutations",
                                "stale_fence": "/v1/mutations",
                                "fence_owner_conflict": "/v1/mutations",
                                "idempotency_conflict": "/v1/mutations",
                            }
                            if code in allowed_errors and path != allowed_errors[code]:
                                raise FenceError("invalid_response", 502)
                            if code == "receipt_missing" and not receipt_path:
                                raise FenceError("invalid_response", 502)
                            raise FenceError(code, response.status_code)
                        result = validate(model, payload)
                    except FenceError as error:
                        if error.status in (413, 422) or error.code == "body_too_large":
                            raise FenceError("invalid_response", 502) from error
                        raise
                    if hasattr(result, "authority_id"):
                        if (
                            self.authority_id is not None
                            and result.authority_id != self.authority_id
                        ):
                            raise FenceError("identity_mismatch", 502)
                    return result, response.status_code
        except (httpx.HTTPError, TimeoutError) as error:
            raise FenceError("endpoint_unavailable", 503) from error

    async def health(self, role):
        health, _ = await self._request(role, "GET", "/health", Health)
        if health.role != role:
            raise FenceError("identity_mismatch", 502)
        if self.authority_id is None:
            self.authority_id = health.authority_id
        return health

    async def lock_status(self):
        return (await self._request("coordinator", "GET", "/v1/lock", LockStatus))[0]

    async def counter_status(self):
        return (await self._request("resource", "GET", "/v1/counter", CounterStatus))[0]

    async def acquire(self, request):
        request = validate(Acquire, request)
        result, status = await self._request(
            "coordinator", "POST", "/v1/acquire", LeaseReply, request, (200, 201)
        )
        self._grant_binding(result, request)
        if result.replayed != (status == 200):
            raise FenceError("invalid_response", 502)
        return result

    def _grant_binding(self, result, request):
        grant = result.grant
        if (
            (grant.boot_id, grant.attempt_id, grant.owner_hash)
            != (request.boot_id, request.attempt_id, token_hash(request.owner_token))
            or (self.authority_id is not None and grant.authority_id != self.authority_id)
            or (isinstance(request, Ownership) and grant.fence != request.fence)
        ):
            raise FenceError("identity_mismatch", 502)

    async def renew(self, ownership):
        ownership = validate(Ownership, ownership)
        result, _ = await self._request("coordinator", "POST", "/v1/renew", LeaseReply, ownership)
        self._grant_binding(result, ownership)
        if result.replayed:
            raise FenceError("invalid_response", 502)
        return result

    async def release(self, ownership):
        ownership = validate(Ownership, ownership)
        result, _ = await self._request("coordinator", "POST", "/v1/release", Released, ownership)
        if any(
            getattr(result, key) != getattr(ownership, key)
            for key in ("boot_id", "attempt_id", "fence")
        ):
            raise FenceError("identity_mismatch", 502)
        return result

    async def mutate(self, mutation):
        mutation = validate(Mutation, mutation)
        result, status = await self._request(
            "resource", "POST", "/v1/mutations", MutationReply, mutation, (200, 201)
        )
        receipt = result.receipt
        if (
            receipt.request_sha256 != digest(operation_binding(mutation))
            or receipt.grant_sha256 != digest(mutation.grant)
            or receipt.owner_hash != token_hash(mutation.owner_token)
            or receipt.fence != mutation.grant.fence
            or receipt.delta != mutation.delta
            or receipt.operation_id != mutation.operation_id
            or receipt.authority_id != mutation.grant.authority_id
            or result.replayed != (status == 200)
        ):
            raise FenceError("identity_mismatch", 502)
        return result

    async def receipt(self, operation_id):
        validate(ReceiptQuery, {"operation_id": operation_id})
        result, _ = await self._request("resource", "GET", "/v1/receipts/" + operation_id, Receipt)
        if result.operation_id != operation_id:
            raise FenceError("identity_mismatch", 502)
        return result


def new_attempt(boot_id):
    return Acquire(boot_id=boot_id, attempt_id=uuid.uuid4().hex, owner_token=secrets.token_hex(32))


def ownership(request, grant):
    return Ownership(**request.model_dump(), fence=grant.fence)


def public_grant(grant):
    return {**grant.model_dump(exclude={"signature"}), "grant_sha256": digest(grant)}
