"""Independent durable fencing, mutation and exact retry receipt in one transaction."""

from .models import (
    MAX_RECORDS,
    FenceError,
    Grant,
    Mutation,
    OperationID,
    Receipt,
    Wire,
    canonical,
    decode,
    digest,
    operation_binding,
    validate,
)
from .storage import Database

SCHEMA = """
CREATE TABLE metadata(role TEXT, authority_id TEXT, key_hash TEXT);
CREATE TABLE state(id INTEGER PRIMARY KEY CHECK(id=1), value INTEGER NOT NULL,
 version INTEGER NOT NULL, highest_fence INTEGER NOT NULL, grant_hash TEXT, owner_hash TEXT);
INSERT INTO state VALUES(1,0,0,0,NULL,NULL);
CREATE TABLE receipts(operation_id TEXT PRIMARY KEY, version INTEGER UNIQUE NOT NULL,
 grant_json TEXT NOT NULL, receipt_json TEXT NOT NULL);
"""


class ReceiptQuery(Wire):
    operation_id: OperationID


class ProtectedCounter(Database):
    def __init__(self, workspace, *, create=False):
        super().__init__(
            workspace, "resource", SCHEMA, {"metadata", "state", "receipts"}, create=create
        )

    def _validate_rows(self, connection):
        rows = list(connection.execute("SELECT * FROM receipts ORDER BY version LIMIT 257"))
        if len(rows) > MAX_RECORDS:
            raise FenceError("storage_invalid", 503)
        value, version, fence, grant_hash, owner = 0, 0, 0, None, None
        for row in rows:
            grant = validate(Grant, decode(row["grant_json"].encode()))
            self.authority.verify(grant)
            receipt = validate(Receipt, decode(row["receipt_json"].encode()))
            binding = {
                "grant_sha256": digest(grant),
                "owner_hash": grant.owner_hash,
                "operation_id": receipt.operation_id,
                "delta": receipt.delta,
            }
            if (
                receipt.request_sha256 != digest(binding)
                or receipt.grant_sha256 != digest(grant)
                or receipt.owner_hash != grant.owner_hash
                or receipt.authority_id != self.authority.authority_id
                or receipt.fence != grant.fence
                or receipt.fence < fence
                or (receipt.fence == fence and receipt.grant_sha256 != grant_hash)
                or receipt.value_before != value
                or receipt.version_before != version
                or row["version"] != receipt.version_after
                or row["operation_id"] != receipt.operation_id
                or row["grant_json"] != canonical(grant)
                or row["receipt_json"] != canonical(receipt)
            ):
                raise FenceError("storage_invalid", 503)
            value, version = receipt.value_after, receipt.version_after
            fence, grant_hash, owner = receipt.fence, receipt.grant_sha256, receipt.owner_hash
        if [tuple(row) for row in connection.execute("SELECT * FROM state")] != [
            (1, value, version, fence, grant_hash, owner)
        ]:
            raise FenceError("storage_invalid", 503)

    def mutate(self, request):
        request = validate(Mutation, request)
        grant = self.authority.verify(request.grant, request.owner_token)
        binding_hash = digest(operation_binding(request))
        with self.transaction(True) as connection:
            row = connection.execute(
                "SELECT receipt_json FROM receipts WHERE operation_id=?", (request.operation_id,)
            ).fetchone()
            if row:
                receipt = validate(Receipt, decode(row[0].encode()))
                if receipt.request_sha256 != binding_hash:
                    raise FenceError("idempotency_conflict")
                return {"receipt": receipt.model_dump(), "replayed": True}
            state = connection.execute("SELECT * FROM state WHERE id=1").fetchone()
            if grant.fence < state["highest_fence"]:
                raise FenceError("stale_fence")
            grant_hash = digest(grant)
            if grant.fence == state["highest_fence"] and (
                grant_hash != state["grant_hash"] or grant.owner_hash != state["owner_hash"]
            ):
                raise FenceError("fence_owner_conflict")
            if state["version"] >= MAX_RECORDS or state["value"] + request.delta > 1_000_000:
                raise FenceError("capacity_exhausted", 429)
            receipt = Receipt(
                schema_version=1,
                resource_id="counter",
                authority_id=self.authority.authority_id,
                operation_id=request.operation_id,
                request_sha256=binding_hash,
                grant_sha256=grant_hash,
                owner_hash=grant.owner_hash,
                fence=grant.fence,
                delta=request.delta,
                value_before=state["value"],
                value_after=state["value"] + request.delta,
                version_before=state["version"],
                version_after=state["version"] + 1,
            )
            connection.execute(
                "UPDATE state SET value=?,version=?,highest_fence=?,grant_hash=?,owner_hash=? "
                "WHERE id=1",
                (
                    receipt.value_after,
                    receipt.version_after,
                    grant.fence,
                    grant_hash,
                    grant.owner_hash,
                ),
            )
            connection.execute(
                "INSERT INTO receipts VALUES (?,?,?,?)",
                (request.operation_id, receipt.version_after, canonical(grant), canonical(receipt)),
            )
            return {"receipt": receipt.model_dump(), "replayed": False}

    def receipt(self, operation_id):
        query = validate(ReceiptQuery, {"operation_id": operation_id})
        with self.transaction() as connection:
            row = connection.execute(
                "SELECT receipt_json FROM receipts WHERE operation_id=?", (query.operation_id,)
            ).fetchone()
            if row is None:
                raise FenceError("receipt_missing", 404)
            return validate(Receipt, decode(row[0].encode())).model_dump()

    def status(self):
        with self.transaction() as connection:
            state = connection.execute("SELECT * FROM state WHERE id=1").fetchone()
            return {
                "authority_id": self.authority.authority_id,
                "resource_id": "counter",
                "value": state["value"],
                "version": state["version"],
                "receipt_count": connection.execute("SELECT count(*) FROM receipts").fetchone()[0],
                "highest_fence": state["highest_fence"],
                "grant_sha256": state["grant_hash"],
                "owner_hash": state["owner_hash"],
            }
