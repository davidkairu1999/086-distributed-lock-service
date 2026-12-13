"""Strict bounded protocol and canonical, secret-free operation bindings."""

import hashlib
import json
import math
from typing import Annotated, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    ValidationError,
    model_validator,
)

MAX_BYTES = 8192
MAX_RECORDS = 256
LEASE_MS = 2000
Hex32 = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{32}$")]
Hex64 = Annotated[str, StringConstraints(pattern=r"^[0-9a-f]{64}$")]
OperationID = Annotated[str, StringConstraints(pattern=r"^[a-z][a-z0-9-]{0,39}$")]
Fence = Annotated[int, Field(strict=True, ge=1, le=MAX_RECORDS)]
Count = Annotated[int, Field(strict=True, ge=0, le=MAX_RECORDS)]
SchemaVersion = Annotated[int, Field(strict=True, ge=1, le=1)]


class FenceError(ValueError):
    def __init__(self, code, status=409):
        self.code = code
        self.status = status
        super().__init__(code)


class Wire(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)


class Acquire(Wire):
    boot_id: Hex32
    attempt_id: Hex32
    owner_token: Hex64 = Field(repr=False)


class Ownership(Acquire):
    fence: Fence


class Grant(Wire):
    schema_version: SchemaVersion
    authority_id: Hex32
    boot_id: Hex32
    resource_id: Literal["counter"]
    attempt_id: Hex32
    fence: Fence
    owner_hash: Hex64
    signature: Hex64 = Field(repr=False)


class Mutation(Wire):
    grant: Grant
    owner_token: Hex64 = Field(repr=False)
    operation_id: OperationID
    delta: Annotated[int, Field(strict=True, ge=1, le=100)]


class LeaseReply(Wire):
    grant: Grant
    remaining_ms: Annotated[int, Field(strict=True, ge=1, le=LEASE_MS)]
    replayed: bool


class ActiveLease(Wire):
    attempt_id: Hex32
    fence: Fence
    owner_hash: Hex64
    remaining_ms: Annotated[int, Field(strict=True, ge=1, le=LEASE_MS)]


class LockStatus(Wire):
    authority_id: Hex32
    boot_id: Hex32
    last_fence: Count
    issued_count: Count
    active: ActiveLease | None

    @model_validator(mode="after")
    def coherent(self):
        if self.last_fence != self.issued_count or (
            self.active is not None and self.active.fence != self.last_fence
        ):
            raise ValueError("inconsistent lock snapshot")
        return self


class Released(Wire):
    status: Literal["released"]
    boot_id: Hex32
    attempt_id: Hex32
    fence: Fence


class Receipt(Wire):
    schema_version: SchemaVersion
    resource_id: Literal["counter"]
    authority_id: Hex32
    operation_id: OperationID
    request_sha256: Hex64
    grant_sha256: Hex64
    owner_hash: Hex64
    fence: Fence
    delta: Annotated[int, Field(strict=True, ge=1, le=100)]
    value_before: Annotated[int, Field(strict=True, ge=0, le=1_000_000)]
    value_after: Annotated[int, Field(strict=True, ge=1, le=1_000_000)]
    version_before: Count
    version_after: Fence

    @model_validator(mode="after")
    def arithmetic(self):
        if (
            self.value_after != self.value_before + self.delta
            or self.version_after != self.version_before + 1
        ):
            raise ValueError("inconsistent mutation receipt")
        return self


class MutationReply(Wire):
    receipt: Receipt
    replayed: bool


class CounterStatus(Wire):
    authority_id: Hex32
    resource_id: Literal["counter"]
    value: Annotated[int, Field(strict=True, ge=0, le=1_000_000)]
    version: Count
    receipt_count: Count
    highest_fence: Count
    grant_sha256: Hex64 | None
    owner_hash: Hex64 | None

    @model_validator(mode="after")
    def coherent(self):
        if self.version != self.receipt_count:
            raise ValueError("inconsistent receipt count")
        empty = self.version == 0
        if (
            empty != (self.value == 0)
            or empty != (self.highest_fence == 0)
            or empty != (self.grant_sha256 is None)
            or empty != (self.owner_hash is None)
            or not self.version <= self.value <= self.version * 100
        ):
            raise ValueError("inconsistent counter snapshot")
        return self


class Health(Wire):
    status: Literal["ready"]
    role: Literal["coordinator", "resource"]
    authority_id: Hex32
    process_id: Hex32
    pid: Annotated[int, Field(strict=True, ge=1)]


def canonical(value):
    if isinstance(value, BaseModel):
        value = value.model_dump()
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def token_hash(token):
    return hashlib.sha256(token.encode("ascii")).hexdigest()


def operation_binding(request):
    return {
        "grant_sha256": digest(request.grant),
        "owner_hash": token_hash(request.owner_token),
        "operation_id": request.operation_id,
        "delta": request.delta,
    }


def validate(model, value):
    try:
        # Revalidate even a model_copy/model_construct value supplied by a caller.
        return model.model_validate(value.model_dump() if isinstance(value, BaseModel) else value)
    except (ValidationError, ValueError, TypeError, UnicodeError) as error:
        raise FenceError("invalid_request", 422) from error


def decode(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    def number(value):
        result = float(value)
        if not math.isfinite(result):
            raise ValueError("nonfinite JSON")
        return result

    def reject(_):
        raise ValueError("nonfinite JSON")

    def inspect(value, depth=0):
        if depth > 12:
            raise ValueError("JSON nesting limit")
        if isinstance(value, str):
            value.encode("utf-8")
        elif isinstance(value, dict):
            for key, item in value.items():
                inspect(key, depth + 1)
                inspect(item, depth + 1)
        elif isinstance(value, list):
            for item in value:
                inspect(item, depth + 1)

    if type(raw) is not bytes or len(raw) > MAX_BYTES:
        raise FenceError("body_too_large", 413)
    try:
        result = json.loads(raw, object_pairs_hook=pairs, parse_constant=reject, parse_float=number)
        if type(result) is not dict:
            raise ValueError("object required")
        inspect(result)
        return result
    except (ValueError, UnicodeError, RecursionError) as error:
        raise FenceError("invalid_json", 422) from error
