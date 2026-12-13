"""Volatile monotonic leases over a durable, never-reused grant ledger."""

import hmac
import time
import uuid

from .models import (
    LEASE_MS,
    MAX_RECORDS,
    Acquire,
    FenceError,
    Grant,
    Ownership,
    canonical,
    decode,
    token_hash,
    validate,
)
from .storage import Database

SCHEMA = """
CREATE TABLE metadata(role TEXT, authority_id TEXT, key_hash TEXT);
CREATE TABLE grants(fence INTEGER PRIMARY KEY, boot_id TEXT NOT NULL,
 attempt_id TEXT NOT NULL, grant_json TEXT NOT NULL, UNIQUE(boot_id,attempt_id));
"""


class Coordinator(Database):
    def __init__(self, workspace, clock_ns=time.monotonic_ns, *, create=False):
        self.boot_id = uuid.uuid4().hex
        self.clock_ns = clock_ns
        self._last_time = None
        self._active = None
        super().__init__(workspace, "coordinator", SCHEMA, {"metadata", "grants"}, create=create)

    def _validate_rows(self, connection):
        rows = list(connection.execute("SELECT * FROM grants ORDER BY fence LIMIT 257"))
        if len(rows) > MAX_RECORDS:
            raise FenceError("storage_invalid", 503)
        for expected, row in enumerate(rows, 1):
            grant = validate(Grant, decode(row["grant_json"].encode()))
            self.authority.verify(grant)
            if (
                row["fence"] != expected
                or grant.fence != expected
                or (row["boot_id"], row["attempt_id"]) != (grant.boot_id, grant.attempt_id)
                or row["grant_json"] != canonical(grant)
            ):
                raise FenceError("storage_invalid", 503)

    def _now(self):
        now = self.clock_ns()
        if (
            type(now) is not int
            or now < 0
            or (self._last_time is not None and now < self._last_time)
        ):
            raise FenceError("invalid_clock", 503)
        self._last_time = now
        if self._active and now >= self._active[1]:
            self._active = None
        return now

    def _reply(self, now, replayed=False):
        grant, expires = self._active
        return {
            "grant": grant.model_dump(),
            "remaining_ms": (expires - now + 999_999) // 1_000_000,
            "replayed": replayed,
        }

    def acquire(self, request):
        request = validate(Acquire, request)
        with self._mutex:
            now = self._now()
            if request.boot_id != self.boot_id:
                raise FenceError("stale_boot")
            owner = token_hash(request.owner_token)
            with self.transaction(True) as connection:
                row = connection.execute(
                    "SELECT grant_json FROM grants WHERE boot_id=? AND attempt_id=?",
                    (request.boot_id, request.attempt_id),
                ).fetchone()
                if row:
                    prior = validate(Grant, decode(row[0].encode()))
                    if not hmac.compare_digest(owner, prior.owner_hash):
                        raise FenceError("attempt_conflict")
                    if not self._active or self._active[0] != prior:
                        raise FenceError("stale_attempt")
                    return self._reply(now, True)
                if self._active:
                    raise FenceError("lease_busy")
                count = connection.execute("SELECT count(*) FROM grants").fetchone()[0]
                if count >= MAX_RECORDS:
                    raise FenceError("capacity_exhausted", 429)
                grant = self.authority.sign(
                    {
                        "schema_version": 1,
                        "authority_id": self.authority.authority_id,
                        "boot_id": self.boot_id,
                        "resource_id": "counter",
                        "attempt_id": request.attempt_id,
                        "fence": count + 1,
                        "owner_hash": owner,
                    }
                )
                connection.execute(
                    "INSERT INTO grants VALUES (?,?,?,?)",
                    (grant.fence, grant.boot_id, grant.attempt_id, canonical(grant)),
                )
            # Publish only after durable commit. A crash can skip a response, never reuse its fence.
            self._active = (grant, now + LEASE_MS * 1_000_000)
            return self._reply(now)

    def _match(self, request):
        if request.boot_id != self.boot_id:
            raise FenceError("stale_boot")
        if not self._active:
            raise FenceError("stale_lease")
        grant = self._active[0]
        if (request.fence, request.attempt_id) != (
            grant.fence,
            grant.attempt_id,
        ) or not hmac.compare_digest(token_hash(request.owner_token), grant.owner_hash):
            raise FenceError("stale_lease")
        return grant

    def renew(self, request):
        request = validate(Ownership, request)
        with self._mutex, self.transaction():
            now = self._now()
            grant = self._match(request)
            self._active = (grant, now + LEASE_MS * 1_000_000)
            return self._reply(now)

    def release(self, request):
        request = validate(Ownership, request)
        with self._mutex, self.transaction():
            self._now()
            grant = self._match(request)
            self._active = None
            return {
                "status": "released",
                "boot_id": self.boot_id,
                "attempt_id": grant.attempt_id,
                "fence": grant.fence,
            }

    def status(self):
        with self._mutex, self.transaction() as connection:
            now = self._now()
            count = connection.execute("SELECT count(*) FROM grants").fetchone()[0]
            active = None
            if self._active:
                grant = self._active[0]
                active = {
                    "attempt_id": grant.attempt_id,
                    "fence": grant.fence,
                    "owner_hash": grant.owner_hash,
                    "remaining_ms": self._reply(now)["remaining_ms"],
                }
            return {
                "authority_id": self.authority.authority_id,
                "boot_id": self.boot_id,
                "last_fence": count,
                "issued_count": count,
                "active": active,
            }
