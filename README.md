# Distributed Lock Service

Project 086 is a local laboratory with one lease coordinator, independent
contenders and a separate protected counter. The coordinator issues durable
increasing fences. The resource verifies signed grants and enforces each fence
in the same SQLite transaction as its mutation and retry receipt.

**A newer fence must reach the resource before it can reject an old writer.**
Lease expiry or release alone cannot revoke a disconnected writer immediately.
The demo deliberately observes this limit before demonstrating stale rejection.
This is a single-coordinator design, without consensus or production fault tolerance.

## Verified authoring results

The final authoring release gate passed **88 tests**, Ruff lint/format, dependency consistency, the hash-locked dependency audit, source/wheel builds and clean installed-wheel verification. Coverage measured **751/824 statements (91.14%)**, **186/228 branches (81.58%)**, and **89.07% combined**. The Python audit checked **53 distributions with zero returned known findings**. Final direct runtime passed all nine checks in **7.125067 seconds**; the independently installed wheel repeated them in **14.522049 seconds**. All recorded cleanup conditions passed. These are bounded synthetic observations, not performance benchmarks.

Exact published-commit Linux CI and the shared portfolio/index checkpoint are tracked separately. Personal learning remains pending.

## Install and run

Python 3.12 on macOS or Linux, with POSIX file locks, is required. No Docker,
model, external broker or cloud account is needed. All sample data is fictional.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
mkdir -p .scratch/build-temp .cache/pip
TMPDIR="$PWD/.scratch/build-temp" PIP_CACHE_DIR="$PWD/.cache/pip" \
  .venv/bin/python -m pip install --no-deps --no-build-isolation -e .
.venv/bin/python scripts/demo.py
```

The actual subprocess demo writes `evidence/runtime.json`, prints the identical
JSON object and retains bounded sanitized child logs. It owns temporary keys,
databases, ports and processes, and cleans up that temporary state. The clean
wheel check retains a separate `evidence/installed-runtime.json`.

For manual use, initialize once, then run the two services in separate terminals:

```sh
mkdir -p .scratch
.venv/bin/fenceguard init --workspace .scratch/locks
.venv/bin/fenceguard coordinator --workspace .scratch/locks --port 18061
.venv/bin/fenceguard resource --workspace .scratch/locks --port 18062
```

From a third terminal:

```sh
.venv/bin/fenceguard status --coordinator-port 18061 --resource-port 18062
.venv/bin/fenceguard contend --coordinator-port 18061 --resource-port 18062 \
  --operation-id sample-one --delta 3
```

Both hosts are fixed to `127.0.0.1`. Explicit ports must differ. The finite
contender acquires once, writes once and releases its own live lease; a busy
lease fails immediately. CLI output never includes bearer owner tokens, grant
signatures or the private signing key. Stop each manual server with Ctrl-C.
Manual state remains until its owner deliberately removes it; initialization
never overwrites an existing or partial workspace.

## Behavior and bounds

- Leases last 2,000 ms on the coordinator's monotonic clock. Renewal resets that
  interval without issuing another fence. Exact active acquisition retry does
  not extend it. Expired or ended attempts cannot resurrect ownership.
- Restart changes the coordinator boot ID and drops all leases, while its
  durable grant ledger preserves increasing fences. Old renew/release/acquire
  requests fail. A resource restart preserves the counter, fence and receipts.
- HMAC-SHA-256 binds the fixed resource, authority, boot, attempt, owner hash and
  fence. The private 0600 authority file remains local and stable across service
  restarts. HMAC does not encrypt loopback HTTP or authenticate human users.
- A fresh mutation below the resource's observed fence fails. The same fence
  also requires the same grant and owner. Counter, fence and receipt commit
  together. Exact committed retry can return its old receipt after a newer fence
  because it has no new effect; a changed operation binding conflicts.
- One workspace retains at most 256 grants and 256 mutation receipts. Deltas are
  strict integers 1–100. Each database is bounded to 8 MiB, uses DELETE journaling,
  FULL synchronization, short transactions and a 250-ms lock wait. Separate
  process locks prevent two service owners of the same database.
- HTTP bodies and replies are at most 8,192 bytes with strict JSON. Uploads have
  a two-second total deadline; typed clients default to a one-second deadline.
  There are no proxy, redirect, arbitrary-host or automatic retry paths.

When a network response is lost, mutation outcome is unknown until the caller
retries the exact operation or reads its receipt. Reacquiring a new lease changes
the operation binding; it is not an exact retry of an earlier command. The CLI
does not persist its private owner token, so application-level retry is exposed
through the typed client during that owner's lifetime.

Do not delete or restore older databases/keys as a recovery shortcut. The fence
guarantee assumes intact durable authority state, local filesystem ownership and
the storage system's fsync behavior. This project does not provide replication,
high availability, malicious-owner tamper resistance or disaster recovery.

## Verification and learning

```sh
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/python -m pytest --cov=fenceguard --cov-branch --cov-report=term-missing
.venv/bin/python scripts/verify_wheel.py
```

See [architecture](docs/architecture.md), [verification](docs/verification.md),
[learning guide](docs/learning-guide.md) and [project report](docs/project-report.md).
Verification documentation distinguishes controlled unit clocks and protocol
peers from the actual independent-process demonstration. Release checks and CI
results are recorded from real runs, not assumed from this command list.

Reserved independent challenge, **unimplemented**: add bounded acquisition
waiting with explicit fairness and cancellation semantics. Personal documentation
review, code walkthrough and independent implementation remain pending.
