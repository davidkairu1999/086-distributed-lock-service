"""Real coordinator, protected resource and independent contenders; sanitized evidence."""

import asyncio
import hashlib
import json
import os
import platform
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from fenceguard.authority import initialize
from fenceguard.client import Configuration, FenceClient, new_attempt, ownership, public_grant
from fenceguard.models import FenceError, Mutation

MAX_LOG = 100000


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def output_path(path, root, *, directory=False):
    path = Path(path)
    if path.is_symlink() or path.resolve() != path or not path.is_relative_to(root):
        raise RuntimeError("redirected demonstration output")
    if path.exists():
        info = path.stat()
        if directory:
            if not stat.S_ISDIR(info.st_mode):
                raise RuntimeError("invalid demonstration directory")
        elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise RuntimeError("invalid demonstration output")
    return path


class Lab:
    def __init__(self, work):
        self.work = work
        self.workspace = work / "state"
        self.children = []
        self.logs = []
        self.gates = []
        self.services = {}
        self.ports = {}
        self.processes = []
        self.clients = []
        self.private_values = []

    def configuration(self):
        return Configuration(self.ports["coordinator"], self.ports["resource"])

    def spawn(self, name, arguments, descriptors=()):
        log = output_path(self.work / f"{name}.jsonl", self.work).open("w")
        self.logs.append(log)
        child = subprocess.Popen(
            [sys.executable, "-I", "-m", "fenceguard", *arguments],
            cwd=self.work,
            stdout=log,
            stderr=log,
            pass_fds=descriptors,
        )
        self.children.append(child)
        self.processes.append({"name": name, "pid": child.pid})
        return child, Path(log.name)

    async def start(self, role):
        suffix = sum(p["name"].startswith(role + "-") for p in self.processes) + 1
        with socket.socket() as endpoint:
            endpoint.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            endpoint.bind(("127.0.0.1", self.ports.get(role, 0)))
            endpoint.listen(32)
            self.ports[role] = endpoint.getsockname()[1]
            child, _ = self.spawn(
                f"{role}-{suffix}",
                [role, "--workspace", str(self.workspace), "--fd", str(endpoint.fileno())],
                (endpoint.fileno(),),
            )
        self.services[role] = child
        # Before the second service starts, a distinct unused peer port is configuration only.
        temporary_port = 1 if self.ports[role] != 1 else 2
        configuration = Configuration(
            self.ports.get("coordinator", temporary_port),
            self.ports.get("resource", temporary_port),
        )
        async with FenceClient(configuration, deadline=0.5) as client:
            self.clients.append(client)
            async with asyncio.timeout(12):
                while True:
                    if child.poll() is not None:
                        raise RuntimeError("owned service exited before readiness")
                    try:
                        health = await client.health(role)
                        assert health.pid == child.pid
                        self.processes[-1].update(
                            role=role,
                            port=self.ports[role],
                            process_id=health.process_id,
                            authority_id=health.authority_id,
                        )
                        return health.model_dump()
                    except FenceError as error:
                        if error.code != "endpoint_unavailable":
                            raise
                    await asyncio.sleep(0.025)

    def contender(self, name, operation, delta, *, gated=False, start_gated=False):
        args = [
            "contend",
            "--coordinator-port",
            str(self.ports["coordinator"]),
            "--resource-port",
            str(self.ports["resource"]),
            "--operation-id",
            operation,
            "--delta",
            str(delta),
        ]
        descriptors = ()
        gate = None
        if gated or start_gated:
            reader, gate = os.pipe()
            descriptors = (reader,)
            args.extend(["--gate-fd" if gated else "--start-fd", str(reader)])
            self.gates.append(gate)
        try:
            child, path = self.spawn(name, args, descriptors)
        finally:
            for descriptor in descriptors:
                os.close(descriptor)
        return child, path, gate

    async def lines(self, child, path, *, complete=False, event="acquired"):
        async with asyncio.timeout(12):
            while True:
                with path.open("rb") as stream:
                    raw = stream.read(MAX_LOG + 1)
                assert len(raw) <= MAX_LOG
                if complete and child.poll() is None:
                    await asyncio.sleep(0.025)
                    continue
                lines = raw.splitlines()
                if lines:
                    values = [json.loads(line) for line in lines]
                    if complete or values[0].get("event") == event:
                        return values
                if child.poll() is not None:
                    raise RuntimeError("contender ended without a structured receipt")
                await asyncio.sleep(0.025)

    @staticmethod
    def stop(child):
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=4)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=3)
        assert child.poll() is not None

    def stop_service(self, role):
        child = self.services[role]
        self.stop(child)
        with socket.socket() as probe:
            probe.settimeout(0.2)
            assert probe.connect_ex(("127.0.0.1", self.ports[role])) != 0
        return {"pid": child.pid, "exit_code": child.returncode}

    def release_gate(self, gate):
        os.write(gate, b"G")
        os.close(gate)
        self.gates.remove(gate)

    def remember(self, attempt, grant):
        self.private_values.extend([attempt.owner_token.encode(), grant.signature.encode()])

    def close(self):
        errors = []
        for gate in list(self.gates):
            try:
                os.close(gate)
                self.gates.remove(gate)
            except OSError:
                errors.append("gate_close")
        for child in reversed(self.children):
            try:
                self.stop(child)
            except Exception:
                errors.append("child_stop")
        for log in self.logs:
            try:
                log.close()
            except OSError:
                errors.append("log_close")
        listeners_closed = True
        for port in self.ports.values():
            with socket.socket() as probe:
                probe.settimeout(0.2)
                listeners_closed &= probe.connect_ex(("127.0.0.1", port)) != 0
        return {
            "owned_processes_exited": all(child.poll() is not None for child in self.children),
            "owned_listeners_closed": listeners_closed,
            "owned_descriptors_closed": not self.gates and all(log.closed for log in self.logs),
            "typed_clients_closed": all(client._client is None for client in self.clients),
            "all_cleanup_attempts_succeeded": not errors,
        }


async def reject(awaitable, code):
    try:
        await awaitable
    except FenceError as error:
        assert error.code == code
        return {"error": error.code, "status": error.status}
    raise AssertionError("expected explicit stale/conflicting operation rejection")


async def expired(client):
    started = time.monotonic()
    async with asyncio.timeout(4):
        while True:
            status = await client.lock_status()
            if status.active is None:
                return {
                    "status": status.model_dump(),
                    "observed_wait_seconds": round(time.monotonic() - started, 6),
                }
            await asyncio.sleep(0.025)


async def own(client, lab):
    attempt = new_attempt((await client.lock_status()).boot_id)
    lease = await client.acquire(attempt)
    lab.remember(attempt, lease.grant)
    return attempt, lease


def write_request(attempt, grant, operation, delta):
    return Mutation(
        grant=grant, owner_token=attempt.owner_token, operation_id=operation, delta=delta
    )


async def exercise(lab, result):
    checks = result["checks"]
    result["stage"] = "start_services"
    result["authority"] = initialize(lab.workspace)
    private_key = json.loads((lab.workspace / "authority.json").read_text())["key"]
    lab.private_values.append(private_key.encode())
    result["health"] = {}
    for role in ("coordinator", "resource"):
        result["health"][role] = await lab.start(role)
    assert len({h["pid"] for h in result["health"].values()}) == 2
    async with FenceClient(lab.configuration()) as client:
        lab.clients.append(client)
        await client.health("coordinator")
        await client.health("resource")
        result["initial_counter"] = (await client.counter_status()).model_dump()
        assert result["initial_counter"]["version"] == 0

        result["stage"] = "lease_retry_renew_expiry"
        first, lease = await own(client, lab)
        await asyncio.sleep(0.1)
        replay = await client.acquire(first)
        assert replay.grant == lease.grant and replay.remaining_ms < lease.remaining_ms
        renewal = await client.renew(ownership(first, lease.grant))
        assert renewal.grant == lease.grant and renewal.remaining_ms == 2000
        result["lease"] = {
            "grant": public_grant(lease.grant),
            "retry_remaining_ms": replay.remaining_ms,
            "renewed_remaining_ms": renewal.remaining_ms,
            "expiry": await expired(client),
        }
        result["lease"]["old_renewal"] = await reject(
            client.renew(ownership(first, lease.grant)), "stale_lease"
        )
        result["lease"]["old_release"] = await reject(
            client.release(ownership(first, lease.grant)), "stale_lease"
        )
        result["lease"]["old_attempt"] = await reject(client.acquire(first), "stale_attempt")
        boundary = write_request(first, lease.grant, "expiry-is-not-revocation", 1)
        result["expiry_scope"] = (await client.mutate(boundary)).model_dump()
        checks["retry_renewal_expiry_and_explicit_resource_limit"] = True

        result["stage"] = "independent_contention"
        denied, denied_log, start_gate = lab.contender(
            "contender-denied", "must-not-write", 100, start_gated=True
        )
        result["denied_contender_ready"] = (await lab.lines(denied, denied_log, event="ready"))[0]
        delayed, delayed_log, gate = lab.contender(
            "contender-delayed", "delayed-write", 50, gated=True
        )
        delayed_acquisition = (await lab.lines(delayed, delayed_log))[0]
        result["delayed_acquisition"] = delayed_acquisition
        lab.release_gate(start_gate)
        denied_outcome = (await lab.lines(denied, denied_log, complete=True))[-1]
        assert denied.returncode == 1 and denied_outcome["error"] == "lease_busy"
        assert (await client.counter_status()).value == 1
        result["contention"] = {"denied": denied_outcome, "expiry": await expired(client)}
        checks["independent_contender_denied_without_effect"] = True

        result["stage"] = "newer_writer_then_delayed_old_writer"
        newer, newer_log, _ = lab.contender("contender-newer", "newer-write", 7)
        newer_outcome = (await lab.lines(newer, newer_log, complete=True))[-1]
        assert newer.returncode == 0 and newer_outcome["status"] == "committed"
        assert newer_outcome["receipt"]["fence"] > delayed_acquisition["grant"]["fence"]
        before = (await client.counter_status()).model_dump()
        assert before["value"] == 8 and before["version"] == 2
        lab.release_gate(gate)
        delayed_outcome = (await lab.lines(delayed, delayed_log, complete=True))[-1]
        assert delayed.returncode == 1 and delayed_outcome["error"] == "stale_fence"
        assert (await client.counter_status()).model_dump() == before
        result["fencing"] = {
            "newer_receipt": newer_outcome["receipt"],
            "delayed": delayed_outcome,
            "counter_after": before,
        }
        checks["resource_rejects_delayed_writer_after_newer_fence"] = True

        result["stage"] = "exact_mutation_retry"
        current, current_lease = await own(client, lab)
        operation = write_request(current, current_lease.grant, "retry-once", 3)
        committed = await client.mutate(operation)
        repeated = await client.mutate(operation)
        assert repeated.replayed and repeated.receipt == committed.receipt
        conflict = await reject(
            client.mutate(operation.model_copy(update={"delta": 4})), "idempotency_conflict"
        )
        result["mutation_retry"] = {
            "receipt": committed.receipt.model_dump(),
            "replayed": True,
            "conflict": conflict,
        }
        assert (await client.counter_status()).value == 11
        checks["exact_retry_and_argument_conflict"] = True

        result["stage"] = "coordinator_restart"
        prior = (await client.lock_status()).model_dump()
        stopped = lab.stop_service("coordinator")
        restarted = await lab.start("coordinator")
        after = (await client.lock_status()).model_dump()
        assert after["boot_id"] != prior["boot_id"] and after["active"] is None
        assert after["last_fence"] == prior["last_fence"]
        restart = {"stopped": stopped, "health": restarted, "before": prior, "after": after}
        result["coordinator_restart"] = restart
        restart["old_renewal"] = await reject(
            client.renew(ownership(current, current_lease.grant)), "stale_boot"
        )
        restart["old_release"] = await reject(
            client.release(ownership(current, current_lease.grant)), "stale_boot"
        )
        restart["old_acquire"] = await reject(client.acquire(current), "stale_boot")
        next_attempt, next_lease = await own(client, lab)
        assert next_lease.grant.fence > current_lease.grant.fence
        next_operation = write_request(
            next_attempt, next_lease.grant, "after-coordinator-restart", 5
        )
        result["restart_mutation"] = (await client.mutate(next_operation)).receipt.model_dump()
        assert (await client.counter_status()).value == 16
        checks["coordinator_restart_preserves_counter_invalidates_leases"] = True

        old_replay = await client.mutate(operation)
        assert old_replay.replayed and old_replay.receipt == committed.receipt
        result["old_committed_replay"] = {
            "receipt_sha256": hashlib.sha256(encoded(old_replay.receipt.model_dump())).hexdigest(),
            "replayed": True,
        }
        result["old_fresh_rejected"] = await reject(
            client.mutate(operation.model_copy(update={"operation_id": "stale-new-operation"})),
            "stale_fence",
        )
        checks["old_exact_replay_has_no_new_effect"] = True

        result["stage"] = "release_reacquire_resource_restart"
        await client.release(ownership(next_attempt, next_lease.grant))
        final_attempt, final_lease = await own(client, lab)
        result["delayed_release"] = await reject(
            client.release(ownership(next_attempt, next_lease.grant)), "stale_lease"
        )
        assert (await client.lock_status()).active.fence == final_lease.grant.fence
        final_operation = write_request(final_attempt, final_lease.grant, "final-write", 2)
        result["final_receipt"] = (await client.mutate(final_operation)).receipt.model_dump()
        await client.release(ownership(final_attempt, final_lease.grant))
        snapshot = (await client.counter_status()).model_dump()
        assert (snapshot["value"], snapshot["version"], snapshot["highest_fence"]) == (18, 5, 6)
        stopped_resource = lab.stop_service("resource")
        fresh_resource = await lab.start("resource")
        assert fresh_resource["process_id"] != result["health"]["resource"]["process_id"]
        assert (await client.counter_status()).model_dump() == snapshot
        assert (await client.receipt("retry-once")) == committed.receipt
        assert (await client.mutate(operation)).receipt == committed.receipt
        await reject(
            client.mutate(operation.model_copy(update={"operation_id": "stale-after-restart"})),
            "stale_fence",
        )
        result["resource_restart"] = {
            "stopped": stopped_resource,
            "health": fresh_resource,
            "preserved": snapshot,
        }
        checks["release_reacquire_and_delayed_release_rejected"] = True
        checks["resource_restart_preserves_fence_counter_and_receipts"] = True

        forged = final_operation.model_copy(
            update={"grant": final_lease.grant.model_copy(update={"fence": 7})}
        )
        result["explicit_forgery_probe"] = await reject(client.mutate(forged), "invalid_grant")
        assert (await client.counter_status()).model_dump() == snapshot
        result["final_counter"] = snapshot
        checks["forged_grant_rejected_without_effect"] = True
    result["stage"] = "scenarios_passed"
    assert len(checks) == 9 and all(checks.values())


def main():
    root = Path.cwd().resolve()
    scratch = output_path(root / ".scratch", root, directory=True)
    evidence = output_path(
        Path(os.environ.get("PROJECT100_EVIDENCE_DIR", str(root / "evidence"))),
        root,
        directory=True,
    )
    scratch.mkdir(exist_ok=True)
    evidence.mkdir(parents=True, exist_ok=True)
    output_path(evidence / "runtime.json", root)
    output_path(evidence / "runtime-logs", root, directory=True)
    result = {
        "status": "FAIL",
        "python": platform.python_version(),
        "platform": platform.platform(),
        "runtime_kind": "independent coordinator, resource and contenders over actual HTTP",
        "configuration": {
            "lease_ms": 2000,
            "resource": "counter",
            "journal": "DELETE",
            "synchronous": "FULL",
        },
        "checks": {},
    }
    started = time.monotonic()
    temporary = None
    private = []
    previous = {}
    failure = None

    def interrupted(signum, _frame):
        raise InterruptedError(f"owned demonstration interrupted by signal {signum}")

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous[sig] = signal.signal(sig, interrupted)
    try:
        with tempfile.TemporaryDirectory(prefix="fence-runtime-", dir=scratch) as directory:
            temporary = Path(directory)
            lab = Lab(temporary)
            private = lab.private_values
            try:
                asyncio.run(exercise(lab, result))
                result["status"] = "PASS"
            finally:
                for sig in previous:
                    signal.signal(sig, signal.SIG_IGN)
                result["cleanup"] = lab.close()
                result["processes"] = lab.processes
                logs = output_path(evidence / "runtime-logs", root, directory=True)
                logs.mkdir(exist_ok=True)
                result["retained_child_logs"] = {}
                for log in sorted(temporary.glob("*.jsonl")):
                    with log.open("rb") as stream:
                        retained = stream.read(MAX_LOG)
                    assert all(value not in retained for value in private)
                    output_path(logs / log.name, root).write_bytes(retained)
                    size = log.stat().st_size
                    result["retained_child_logs"][log.name] = {
                        "sha256": hashlib.sha256(retained).hexdigest(),
                        "retained_bytes": len(retained),
                        "observed_bytes": size,
                        "truncated": size > len(retained),
                    }
    except BaseException as error:
        failure = error
        result["status"] = "FAIL"
        result["failure"] = {
            "exception_type": type(error).__name__,
            "code": getattr(error, "code", "scenario_failed"),
        }
    finally:
        result.setdefault("cleanup", {})["owned_temporary_state_removed"] = (
            temporary is None or not temporary.exists()
        )
        if not all(result["cleanup"].values()):
            result["status"] = "FAIL"
        result["observed_seconds"] = round(time.monotonic() - started, 6)
        raw = encoded(result) + b"\n"
        if any(value in raw for value in private):
            raise RuntimeError("private protocol material detected before evidence publication")
        if len(raw) > 16000:
            result["status"] = "FAIL"
            result["receipt_size_limit_exceeded"] = True
            raw = encoded(result) + b"\n"
        output_path(evidence / "runtime.json", root).write_bytes(raw)
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        sys.stdout.write(raw.decode())
    if failure is not None or result["status"] != "PASS":
        raise RuntimeError("fencing demonstration failed; see sanitized receipt") from None


if __name__ == "__main__":
    main()
