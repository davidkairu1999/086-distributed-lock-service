"""Deterministic lease boundaries, true SQLite persistence and exclusive ownership."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from fenceguard.client import new_attempt, ownership
from fenceguard.coordinator import Coordinator
from fenceguard.models import FenceError

from .conftest import acquire


def test_retry_without_extension_and_renewal_without_fence(coordinator, clock):
    request, grant = acquire(coordinator)
    clock.advance(500)
    replay = coordinator.acquire(request)
    assert replay["replayed"] and replay["remaining_ms"] == 1500
    assert replay["grant"] == grant.model_dump()
    renewal = coordinator.renew(ownership(request, grant))
    assert renewal["remaining_ms"] == 2000 and not renewal["replayed"]
    assert renewal["grant"] == grant.model_dump()
    assert coordinator.status()["last_fence"] == 1


@pytest.mark.parametrize("elapsed,live", [(1999, True), (2000, False), (2001, False)])
def test_exact_expiry_boundary(coordinator, clock, elapsed, live):
    request, grant = acquire(coordinator)
    clock.advance(elapsed)
    assert (coordinator.status()["active"] is not None) == live
    if live:
        assert coordinator.renew(ownership(request, grant))["remaining_ms"] == 2000
    else:
        for action in (coordinator.renew, coordinator.release):
            with pytest.raises(FenceError, match="stale_lease"):
                action(ownership(request, grant))
        with pytest.raises(FenceError, match="stale_attempt"):
            coordinator.acquire(request)


def test_conflict_and_delayed_owner_cannot_replace(coordinator):
    old, first = acquire(coordinator)
    with pytest.raises(FenceError, match="lease_busy"):
        acquire(coordinator)
    with pytest.raises(FenceError, match="attempt_conflict"):
        coordinator.acquire(old.model_copy(update={"owner_token": "a" * 64}))
    coordinator.release(ownership(old, first))
    fresh, second = acquire(coordinator)
    assert second.fence == first.fence + 1
    for action in (coordinator.renew, coordinator.release):
        with pytest.raises(FenceError, match="stale_lease"):
            action(ownership(old, first))
    assert coordinator.status()["active"]["owner_hash"] == second.owner_hash
    coordinator.release(ownership(fresh, second))


def test_restart_invalidates_lease_preserves_counter(workspace, coordinator):
    request, grant = acquire(coordinator)
    coordinator.close()
    fresh = Coordinator(workspace)
    try:
        assert fresh.boot_id != grant.boot_id
        assert fresh.status()["active"] is None
        assert fresh.status()["last_fence"] == 1
        for action, value in (
            (fresh.acquire, request),
            (fresh.renew, ownership(request, grant)),
            (fresh.release, ownership(request, grant)),
        ):
            with pytest.raises(FenceError, match="stale_boot"):
                action(value)
        assert acquire(fresh)[1].fence == 2
    finally:
        fresh.close()


def test_concurrent_attempts_have_one_owner(coordinator):
    def attempt(_):
        try:
            return coordinator.acquire(new_attempt(coordinator.boot_id))["grant"]["fence"]
        except FenceError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(attempt, range(20)))
    assert outcomes.count(1) == 1 and outcomes.count("lease_busy") == 19
    assert coordinator.status()["issued_count"] == 1


@pytest.mark.parametrize("bad", [-1, True, 1.5, float("inf"), None, 99_000_000_000])
def test_invalid_clock_does_not_change_ownership(coordinator, clock, bad):
    _, grant = acquire(coordinator)
    original = clock.value
    clock.value = bad
    with pytest.raises(FenceError, match="invalid_clock"):
        coordinator.status()
    clock.value = original
    assert coordinator.status()["active"]["fence"] == grant.fence


def test_capacity_never_reuses_fence(coordinator):
    for expected in range(1, 257):
        request, grant = acquire(coordinator)
        assert grant.fence == expected
        coordinator.release(ownership(request, grant))
    with pytest.raises(FenceError, match="capacity_exhausted"):
        acquire(coordinator)
    assert coordinator.status()["last_fence"] == 256


def test_transaction_failure_rolls_back_grant(coordinator):
    # Explicit test-only SQL trigger injects a failure; no trigger is allowed on reopen.
    coordinator.connection.execute(
        "CREATE TEMP TRIGGER fail BEFORE INSERT ON grants BEGIN SELECT RAISE(ABORT,'test'); END"
    )
    with pytest.raises(FenceError, match="storage_invalid"):
        acquire(coordinator)
    assert coordinator.status()["last_fence"] == 0
    assert coordinator.status()["active"] is None
