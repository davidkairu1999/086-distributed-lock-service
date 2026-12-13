# Architecture and correctness boundaries

The coordinator and protected resource are separate HTTP processes with separate
SQLite databases. A client-generated opaque owner token belongs to one acquisition
attempt. The coordinator stores only its hash, issues an HMAC-bound grant and
keeps the current lease deadline in memory. The resource never calls back to the
coordinator during a transaction.

```mermaid
sequenceDiagram
    participant A as Contender A
    participant C as Coordinator
    participant B as Contender B
    participant R as Protected counter
    A->>C: Acquire attempt and owner token
    C->>C: Commit next durable fence
    C-->>A: Signed grant with fence N
    B->>C: Acquire while A is live
    C-->>B: lease_busy
    Note over A,C: A pauses; lease expires
    B->>C: New acquisition attempt
    C-->>B: Signed grant with fence N+1
    B->>R: Grant N+1, operation and delta
    R->>R: Atomic fence + counter + receipt commit
    A->>R: Delayed fresh operation with fence N
    R-->>A: stale_fence
```

## Lease state

Every coordinator operation holds one lock and samples `time.monotonic_ns` once.
An active lease expires at `now >= deadline`; renewal before that boundary sets
a new two-second deadline without issuing a fence. Exact active acquisition
replay returns the same grant without extending the deadline. Persisted attempt
records prevent an ended attempt from being used again within the same boot.
Conflicting owner reuse fails. Release and renewal match boot, attempt, fence
and owner hash, so an old caller cannot remove or renew a newer lease.

Each startup creates a new boot ID and restores no lease deadlines. The durable
ledger remains consecutive from 1 through its last fence. Increment and grant
insertion commit together before the in-memory lease or response is published.
A crash after commit can consume a fence without delivering a response; it
cannot justify reusing that fence. The next boot requires a new acquisition
attempt and issues a greater fence.

Monotonic times are local to the running process and never serialized as wall
expiry timestamps. Remaining milliseconds are observation-time values, not a
guarantee that a reply remains usable throughout later network delay. Clocks
must make monotonic progress during operation; platform suspend behavior is not
a cross-machine clock guarantee. Wall-clock time does not determine ownership.

## Independent resource enforcement

The authority file is private mode 0600. Its stable random key signs a domain-
separated canonical grant binding schema, authority, resource, boot, attempt,
fence and owner hash. The resource verifies this HMAC and the supplied owner's
hash. A caller cannot simply invent a greater fence without the authority key.
Local processes and the filesystem owner are trusted; this is not production
identity management, TLS or protection from a malicious host owner.

One resource transaction looks up an operation ID, verifies its exact binding,
compares the fence, checks capacity, changes the counter and inserts its receipt.
Lower fences fail. Equal fences require the same full grant and owner. A newly
accepted greater fence becomes durable in the same commit as the mutation.
Receipt arithmetic and versions form one continuous history.

Exact committed replay is checked before rejecting an old fence: it returns the
original receipt with no new effect. A different delta, owner or grant under the
same operation ID conflicts. A fresh operation using that old fence fails.
The client must retain the original private grant/token during a network retry;
reacquisition changes the binding and is not an exact retry.

**Expiry alone does not immediately revoke a disconnected writer at the resource.**
The resource does not know a newer lease exists until it receives a greater
signed fence. The genuine demo explicitly allows an expired first grant to write
before a newer fence arrives, then proves a delayed old writer is rejected after
the newer fence commits. Same-owner writes after release have this same limit.

## Persistence and bounds

Each service has a distinct process-scoped file lock and SQLite database using
DELETE journaling, FULL synchronization, a 250-ms busy timeout and short read or
write transactions. No database transaction crosses an HTTP operation. Reopen
validates application/schema identity, private authority binding, table scope,
grant signatures, contiguous grant fences, receipt arithmetic, request hashes,
nondecreasing resource fences and final state/history agreement.

Grants and receipts are each limited to 256; counter deltas are strict integers
1–100. Exhaustion fails explicitly rather than evicting replay history or resetting
a fence. Databases are bounded to 8 MiB. Paths must be physically within the
current working root, with no symbolic-link components, hardlinked files or
unsafe sidecars. Initialization refuses existing or partial state.

The HTTP boundary has strict typed schemas, 8-KiB bodies/replies, a two-second
upload deadline and a one-second default total client deadline. Clients bind
responses to the expected role, authority, operation and request hash. They use
only explicit loopback endpoints, disable proxies and redirects, and close
streamed responses on errors or cancellation. A timeout can leave a mutation's
outcome unknown; exact retry resolves that uncertainty without another effect.

The demo's inherited descriptor barriers only synchronize finite test processes.
They are absent from the HTTP service and do not implement an acquisition wait
queue, fairness or server-side cancellation semantics.

## Limits

This is one local coordinator and one cooperating resource. It has no consensus,
replication, automatic failover, production fault tolerance, hostile-owner
tamper resistance or disaster recovery. SQLite/fsync guarantees depend on intact
local storage. Restoring old databases or replacing the authority key is not a
supported recovery procedure. Reopen checks detect inconsistencies under trusted
ownership; they do not establish authenticity against an owner who can rewrite
all state and signing material.

The reserved challenge remains unimplemented: **Add bounded acquisition waiting
with explicit fairness and cancellation semantics.**
