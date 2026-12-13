"""Private, workspace-scoped signing authority; never serialize it to evidence."""

import hashlib
import hmac
import os
import secrets
import stat
import uuid
from pathlib import Path

from .models import FenceError, Grant, canonical, decode, token_hash, validate

MAX_DATABASE = 8 * 1024 * 1024


def safe_path(path, *, directory=False, exists=True, limit=MAX_DATABASE):
    path = Path(path).absolute()
    root = Path.cwd().resolve()
    if path.resolve() != path or not path.is_relative_to(root) or not path.parent.is_dir():
        raise FenceError("unsafe_path", 422)
    if path.exists():
        info = path.stat()
        valid = stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode)
        if not valid or (not directory and (info.st_nlink != 1 or info.st_size > limit)):
            raise FenceError("unsafe_path", 422)
    elif exists:
        raise FenceError("workspace_missing", 422)
    return path


def read_private(path):
    path = safe_path(path, limit=1024)
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_mode & 0o077
            or info.st_size > 1024
        ):
            raise FenceError("invalid_authority", 503)
        raw = os.read(descriptor, 1025)
        if len(raw) > 1024:
            raise FenceError("invalid_authority", 503)
        return decode(raw)
    finally:
        os.close(descriptor)


class Authority:
    def __init__(self, workspace):
        self.workspace = safe_path(workspace, directory=True)
        try:
            data = read_private(self.workspace / "authority.json")
            if set(data) != {"schema_version", "authority_id", "key"}:
                raise ValueError("authority fields")
            import re

            if (
                type(data["schema_version"]) is not int
                or data["schema_version"] != 1
                or not isinstance(data["authority_id"], str)
                or not re.fullmatch(r"[0-9a-f]{32}", data["authority_id"])
                or not isinstance(data["key"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", data["key"])
            ):
                raise ValueError("authority types")
            self.authority_id = data["authority_id"]
            self._key = bytes.fromhex(data["key"])
            self.key_hash = hashlib.sha256(self._key).hexdigest()
        except (OSError, ValueError, KeyError, TypeError) as error:
            raise FenceError("invalid_authority", 503) from error

    def sign(self, payload):
        signature = hmac.new(
            self._key, b"fenceguard-grant-v1\0" + canonical(payload).encode(), hashlib.sha256
        ).hexdigest()
        return validate(Grant, {**payload, "signature": signature})

    def verify(self, grant, owner_token=None):
        grant = validate(Grant, grant)
        payload = grant.model_dump(exclude={"signature"})
        expected = self.sign(payload)
        if grant.authority_id != self.authority_id or not hmac.compare_digest(
            grant.signature, expected.signature
        ):
            raise FenceError("invalid_grant", 403)
        if owner_token is not None and not hmac.compare_digest(
            grant.owner_hash, token_hash(owner_token)
        ):
            raise FenceError("invalid_grant", 403)
        return grant


def initialize(workspace):
    path = safe_path(workspace, directory=True, exists=False)
    if path.exists():
        raise FenceError("workspace_exists", 409)
    try:
        path.mkdir(mode=0o700)
        payload = {
            "schema_version": 1,
            "authority_id": uuid.uuid4().hex,
            "key": secrets.token_hex(32),
        }
        descriptor = os.open(path / "authority.json", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as output:
            output.write(canonical(payload).encode())
            output.flush()
            os.fsync(output.fileno())
        from .coordinator import Coordinator
        from .resource import ProtectedCounter

        for model in (Coordinator, ProtectedCounter):
            store = model(path, create=True)
            store.close()
        descriptor = os.open(path, os.O_RDONLY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        return {"status": "initialized", "authority_id": payload["authority_id"]}
    except OSError as error:
        # Preserve partial initialization for inspection; never overwrite on retry.
        raise FenceError("initialization_failed", 503) from error
