"""Path, ownership and persisted cross-record validation boundaries."""

import json
import os
import sqlite3

import pytest

from fenceguard.authority import Authority, initialize
from fenceguard.coordinator import Coordinator
from fenceguard.models import FenceError
from fenceguard.resource import ProtectedCounter

from .conftest import acquire
from .test_resource import mutation


def test_init_never_overwrites_and_key_private(workspace):
    authority = workspace / "authority.json"
    original = authority.read_bytes()
    assert authority.stat().st_mode & 0o777 == 0o600
    with pytest.raises(FenceError, match="workspace_exists"):
        initialize(workspace)
    assert authority.read_bytes() == original


def test_process_lock_and_safe_reopen(workspace, coordinator):
    with pytest.raises(FenceError):
        Coordinator(workspace)
    coordinator.close()
    reopened = Coordinator(workspace)
    reopened.close()


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "fifo", "oversized"])
def test_unsafe_database_rejected(workspace, kind):
    path = workspace / "resource.sqlite3"
    path.unlink()
    target = workspace / "other"
    target.write_bytes(b"safe")
    if kind == "symlink":
        path.symlink_to(target)
    elif kind == "hardlink":
        os.link(target, path)
    elif kind == "fifo":
        os.mkfifo(path)
    else:
        with path.open("wb") as output:
            output.truncate(8 * 1024 * 1024 + 1)
    with pytest.raises(FenceError):
        ProtectedCounter(workspace)
    assert target.read_bytes() == b"safe"


def test_sidecar_and_workspace_symlinks_rejected(workspace):
    target = workspace / "other"
    target.write_text("safe")
    (workspace / "coordinator.sqlite3-journal").symlink_to(target)
    with pytest.raises(FenceError):
        Coordinator(workspace)
    alias = workspace.parent / "alias"
    alias.symlink_to(workspace, target_is_directory=True)
    with pytest.raises(FenceError):
        Authority(alias)
    assert target.read_text() == "safe"


@pytest.mark.parametrize("change", ["mode", "key", "extra", "duplicate", "boolean-version"])
def test_authority_validation(workspace, change):
    path = workspace / "authority.json"
    value = json.loads(path.read_text())
    if change == "mode":
        path.chmod(0o644)
    elif change == "duplicate":
        path.write_text('{"key":"x","key":"y"}')
    else:
        if change == "key":
            value["key"] = "bad"
        elif change == "extra":
            value["extra"] = 1
        else:
            value["schema_version"] = True
        path.write_text(json.dumps(value))
    with pytest.raises(FenceError):
        Authority(workspace)


@pytest.mark.parametrize("change", ["state", "receipt", "grant", "table", "version", "metadata"])
def test_corrupt_resource_reopen_rejected(workspace, coordinator, resource, change):
    request, grant = acquire(coordinator)
    resource.mutate(mutation(request, grant))
    resource.close()
    with sqlite3.connect(workspace / "resource.sqlite3") as connection:
        if change == "state":
            connection.execute("UPDATE state SET value=99")
        elif change == "receipt":
            connection.execute("UPDATE receipts SET receipt_json='{}'")
        elif change == "grant":
            connection.execute("UPDATE receipts SET grant_json='{}'")
        elif change == "table":
            connection.execute("CREATE TABLE unrelated(value)")
        elif change == "version":
            connection.execute("PRAGMA user_version=2")
        else:
            connection.execute("UPDATE metadata SET role='coordinator'")
    with pytest.raises(FenceError):
        ProtectedCounter(workspace)


def test_grant_gap_and_changed_key_rejected(workspace, coordinator):
    acquire(coordinator)
    coordinator.close()
    with sqlite3.connect(workspace / "coordinator.sqlite3") as connection:
        connection.execute("UPDATE grants SET fence=2")
    with pytest.raises(FenceError):
        Coordinator(workspace)
    path = workspace / "authority.json"
    value = json.loads(path.read_text())
    value["key"] = "f" * 64
    path.write_text(json.dumps(value))
    with pytest.raises(FenceError):
        ProtectedCounter(workspace)


def test_external_database_lock_is_bounded_structured(workspace, coordinator):
    connection = sqlite3.connect(workspace / "coordinator.sqlite3", isolation_level=None)
    connection.execute("BEGIN EXCLUSIVE")
    try:
        with pytest.raises(FenceError, match="storage_busy"):
            coordinator.status()
    finally:
        connection.rollback()
        connection.close()
