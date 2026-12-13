"""Real local SQLite, with controlled lease time rather than live servers."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from fenceguard.client import ownership
from fenceguard.models import FenceError, Mutation
from fenceguard.resource import ProtectedCounter

from .conftest import acquire


def mutation(request, grant, operation="first", delta=3):
    return Mutation(
        grant=grant, owner_token=request.owner_token, operation_id=operation, delta=delta
    )


def test_fencing_and_old_committed_replay(coordinator, resource, clock):
    first, old = acquire(coordinator)
    original = mutation(first, old)
    receipt = resource.mutate(original)
    assert receipt["receipt"]["value_after"] == 3
    clock.advance(2000)
    # Expiry alone does not revoke a grant at the resource.
    resource.mutate(mutation(first, old, "before-new-fence", 2))
    newer, grant = acquire(coordinator)
    resource.mutate(mutation(newer, grant, "newer", 7))
    before = resource.status()
    assert (before["value"], before["version"], before["highest_fence"]) == (12, 3, 2)
    with pytest.raises(FenceError, match="stale_fence"):
        resource.mutate(mutation(first, old, "delayed"))
    replay = resource.mutate(original)
    assert replay["replayed"] and replay["receipt"] == receipt["receipt"]
    assert resource.status() == before
    with pytest.raises(FenceError, match="idempotency_conflict"):
        resource.mutate(original.model_copy(update={"delta": 9}))


def test_tampered_or_wrong_owner_rejected(coordinator, resource):
    request, grant = acquire(coordinator)
    before = resource.status()
    for forged in (
        grant.model_copy(update={"fence": 2}),
        grant.model_copy(update={"signature": "0" * 64}),
        grant.model_copy(update={"authority_id": "0" * 32}),
    ):
        with pytest.raises(FenceError, match="invalid_grant"):
            resource.mutate(mutation(request, forged))
    with pytest.raises(FenceError, match="invalid_grant"):
        resource.mutate(mutation(request, grant).model_copy(update={"owner_token": "a" * 64}))
    assert resource.status() == before


def test_same_fence_different_valid_binding_rejected(coordinator, resource):
    request, grant = acquire(coordinator)
    resource.mutate(mutation(request, grant))
    # Test-only authority signs an impossible second grant to test the independent guard.
    payload = grant.model_dump(exclude={"signature"})
    payload["attempt_id"] = "f" * 32
    other = resource.authority.sign(payload)
    with pytest.raises(FenceError, match="fence_owner_conflict"):
        resource.mutate(mutation(request, other, "forged-binding"))
    assert resource.status()["value"] == 3


def test_restart_preserves_fence_receipts_and_owner(workspace, coordinator, resource):
    request, grant = acquire(coordinator)
    original = mutation(request, grant)
    response = resource.mutate(original)
    expected = resource.status()
    resource.close()
    reopened = ProtectedCounter(workspace)
    try:
        assert reopened.status() == expected
        assert reopened.receipt("first") == response["receipt"]
        assert reopened.mutate(original) == {**response, "replayed": True}
        assert reopened.status() == expected
    finally:
        reopened.close()


def test_atomic_failure_has_no_effect(coordinator, resource):
    request, grant = acquire(coordinator)
    before = resource.status()
    resource.connection.execute(
        "CREATE TEMP TRIGGER fail BEFORE INSERT ON receipts BEGIN SELECT RAISE(ABORT,'test'); END"
    )
    with pytest.raises(FenceError, match="storage_invalid"):
        resource.mutate(mutation(request, grant))
    assert resource.status() == before


def test_concurrent_same_operation_commits_once(coordinator, resource):
    request, grant = acquire(coordinator)
    value = mutation(request, grant)
    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(lambda _: resource.mutate(value), range(20)))
    assert sum(not r["replayed"] for r in results) == 1
    assert all(r["receipt"] == results[0]["receipt"] for r in results)
    assert resource.status()["value"] == 3 and resource.status()["version"] == 1


def test_capacity_does_not_advance_fence(coordinator, resource):
    request, grant = acquire(coordinator)
    for number in range(256):
        resource.mutate(mutation(request, grant, f"operation-{number}", 1))
    coordinator.release(ownership(request, grant))
    next_request, next_grant = acquire(coordinator)
    before = resource.status()
    with pytest.raises(FenceError, match="capacity_exhausted"):
        resource.mutate(mutation(next_request, next_grant, "exhausted"))
    assert resource.status() == before
    assert resource.mutate(mutation(request, grant, "operation-0", 1))["replayed"]


def test_missing_receipt_and_closed_store(resource):
    with pytest.raises(FenceError, match="receipt_missing"):
        resource.receipt("absent")
    resource.close()
    with pytest.raises(FenceError, match="storage_closed"):
        resource.status()
