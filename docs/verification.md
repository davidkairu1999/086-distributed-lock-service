# Verification record

The implementation author ran 88 focused tests with statement and branch
coverage on Python 3.12.2/macOS. They passed; combined coverage reported 89%.
Ruff lint and formatting checks passed. Final aggregate quality, installed-wheel execution and dependency audit now passed as recorded below. Exact-commit GitHub Actions remains a separately verified publication gate.

Unit tests exercise actual temporary SQLite databases with controlled clocks,
transaction-failure injection and concurrent callers. Protocol tests use ASGI
or explicit fake byte-stream peers. Those tests establish deterministic boundary
behavior; they are not represented as independent-process runtime evidence.

The suite covers lease expiry exactly at the boundary, renewal without another
fence, active retry without extension, ended/conflicting attempt reuse, stale
renew/release, restart boot invalidation, concurrent exclusive ownership, capacity,
safe paths and process locks. Resource checks cover signed-field tampering,
same-fence binding, old exact replay, stale fresh writes, atomic rollback,
receipt consistency, reopen corruption and response deadline/cancellation cleanup.

## First actual run and scheduling correction

[The first real receipt](first-runtime.json) is retained with status FAIL. The
scenario expected a freshly started second Python contender to lose contention,
but startup consumed the first contender's two-second lease. The second process
legitimately obtained fence 3 and wrote delta 100, producing value 101. This was
a demonstration scheduling error, not a broken exclusivity rule. All six cleanup
flags were true, and earlier successful observations were retained.

The harness was corrected by starting the competing process first and waiting
for an explicit readiness signal. Its bounded inherited pre-acquisition barrier
is released only after the delayed owner has acquired its lease. This tests real
contention without assuming a process import/startup duration. Lease duration and
server acquisition behavior were unchanged. The original failed receipt was not
overwritten or relabeled.

## Corrected actual run

[The corrected receipt](corrected-runtime.json) records PASS in 17.173737 seconds:
two service processes, three independent contender processes and actual loopback
HTTP. Both services were also restarted as separate new processes. All nine
scenario checks and all six cleanup checks passed. Runtime stdout was exactly
equal to the 9,922-byte JSON receipt. This small observation is not a throughput,
latency or production availability benchmark.

| Actual observation | Result |
| --- | --- |
| Active retry and renewal | Same grant/fence; replay did not extend the lease |
| Real expiry | Old renew, release and attempt reuse rejected |
| Expiry scope | Expired grant wrote delta 1 before any newer fence reached resource |
| Independent contention | Ready second contender received `lease_busy`, with no effect |
| Delayed writer | Fence 2 writer received `stale_fence` after fence 3 committed delta 7 |
| Exact mutation retry | Delta 3 committed once; exact replay retained receipt; changed delta conflicted |
| Coordinator restart | New boot, no active lease, preserved ledger; next fence increased |
| Old committed replay | Original receipt returned without an extra effect after greater fences |
| Resource restart | Counter, receipts and highest fence persisted; stale fresh write still rejected |
| Explicit forgery probe | Changed signed fence rejected without mutation |

The final independent arithmetic is `1 + 7 + 3 + 5 + 2 = 18`, with five committed
mutations and highest observed fence 6. All owner tokens, signatures and private
key bytes remain absent from published receipts. Public records contain only
nonsecret identifiers, fingerprints and immutable effect receipts. Bounded child
log hashes describe retained bytes and explicitly state truncation.

The final release runner executes a fresh direct demo and a separate clean wheel
demo. It checks source preservation and retains their results separately from
these first-run records. No favorable run erases an earlier failed observation.

## Recorded authoring verification — 2026-12-12 (America/New_York)

The full quality runner passed Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel real runtime demonstration.

- Tests: 88 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 751/824 (91.14%).
- Branches: 186/228 (81.58%).
- Combined coverage: 89.07%.
- Dependency audit: 53 distributions, 0 known findings at audit time.
- Direct actual runtime: PASS; 9 named scenario checks, reported separately from pytest cases.
- Clean installed wheel: real network/process demonstration passed from outside the source tree; temporary environment removed.
- Scoped cleanup: every recorded direct and installed-runtime cleanup condition passed.

Measurements: [quality.json](quality.json), [direct runtime](runtime.json), [installed runtime](installed-runtime.json), and [captured demonstration](demo.txt). The two runtime executions are repeated verification, not distinct feature or test-case counts. Their timings are measurements of a tiny synthetic demonstration, not throughput or scalability benchmarks.

This authoring evidence is distinct from Linux GitHub Actions. The batch release checkpoint records the matching published SHA and successful CI run. Source fingerprints cover program, tests, runtime scripts and dependency/CI configuration; report sealing happens afterward. The authoring archive hash describes the archive built during that gate, before these measured reports were sealed. CI builds the published documentation too. Dependency audit coverage does not constitute a complete native-library or infrastructure security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
