# Project 086 — Distributed Lock Service

Built a bounded local lease coordinator, independently running contenders and a
separate protected counter. Durable increasing fencing tokens and signed grants
bind ownership; the resource atomically enforces the fence alongside a mutation
and immutable exact-retry receipt. Coordinator restart drops leases while retaining
fence history, and resource restart preserves state and receipt history.

The corrected genuine process demonstration observed contention, real expiration,
renewal/release, both restarts, reacquisition and a delayed stale writer rejected
after the resource observed a newer token. It finished at counter 18, version 5
and highest fence 6 with all owned resources cleaned up. The initial scheduling
failure is preserved and explained in [verification](verification.md), alongside
the actual corrected receipt. It is not presented as a project correctness PASS.

The final authoring release gate passed **88 tests**, Ruff lint/format, dependency consistency, the hash-locked dependency audit, source/wheel builds and clean installed-wheel verification. Coverage measured **751/824 statements (91.14%)**, **186/228 branches (81.58%)**, and **89.07% combined**. The Python audit checked **53 distributions with zero returned known findings**. Final direct runtime passed all nine checks in **7.125067 seconds**; the independently installed wheel repeated them in **14.522049 seconds**. All recorded cleanup conditions passed. These are bounded synthetic observations, not performance benchmarks.

[Final direct receipt](runtime.json), [installed receipt](installed-runtime.json) and [measured quality](quality.json) are separate from the preserved first failure and corrected development pilot.

The implementation uses Python, FastAPI, Pydantic, HTTPX, SQLite, monotonic clocks,
HMAC-SHA-256 and POSIX process locks. Automated tests distinguish deterministic
clock/protocol cases from real multiprocess behavior. Release tooling separately
checks packaging, installed-wheel execution, dependency audit and published CI.

The core limitation is explicit: fencing cannot revoke an old writer merely
because its lease expired. Rejection is assured after a newer fence reaches the
cooperating resource. This is a single-coordinator educational system without
consensus, replication, production fault tolerance or safe stale-backup recovery.

Résumé draft, subject to personal review: Built a local distributed-lock laboratory
with durable fencing tokens, independently enforced resource writes and idempotent
receipts; verified contention, expiry, process restarts and delayed-writer rejection
using independent HTTP processes.

Personal documentation review, code walkthrough and independent change remain
**Pending**. The reserved fair acquisition-waiting/cancellation challenge remains
**unimplemented**. Publication and downstream portfolio/index status are established
by the parent mission's actual release receipts, not inferred from this report.
