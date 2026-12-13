# Personal learning guide — pending

Implementation evidence does not establish personal mastery. Documentation review,
personal code walkthrough and an independently implemented change remain pending.

1. Trace one acquisition through canonical ownership input, the durable grant
   commit and the volatile lease deadline. Explain why a lost response does not
   justify reusing a fence.
2. Walk through the resource transaction and its exact retry binding. Explain why
   an old committed receipt may be returned after a newer fence while a fresh old
   operation is rejected.
3. Explain the actual first-demo failure using the observed fence/value receipt.
   Distinguish process-readiness synchronization from adding server-side waiting.
4. Compare coordinator and resource restart. Identify what is intentionally lost,
   what remains durable and why monotonic timestamps are not restored.
5. Describe the gap between lease expiry and a newer fence reaching a resource.
   Explain why HMAC proves issuance but does not prove that a grant remains live.
6. Review path, schema, capacity and deadline bounds. State which assumptions
   depend on trusted local ownership and intact storage.

## Source reading order and core concepts

Read `fenceguard/models.py` for strict wire contracts, `storage.py` for ownership and transaction guards, `authority.py` for signed grant validation, `coordinator.py` for acquisition and lease state, and `resource.py` for fenced mutations. Continue through `api.py`, `client.py`, `__main__.py`, `scripts/demo.py` and the corresponding tests.

A lease gives a holder a limited period of coordination ownership. A fencing token is an increasing number that the protected resource compares with the greatest number it has already accepted. That comparison rejects an older writer only after a newer fence reaches the resource. An HMAC authenticates who issued the grant; it does not establish that the grant's lease is still active. An idempotency receipt binds a request identifier to one exact operation and its committed result, allowing an identical retry without another mutation.

## Prediction and debugging exercises

Before running the demonstration, predict whether an expired holder can write before the resource has seen a newer fence. Then predict the result of a fresh old-holder operation and of an exact previously committed retry after the newer fence. Compare your predictions with the receipt and identify the responsible transaction checks.

Draw the state after coordinator restart and after resource restart separately. Explain why restoring an old monotonic deadline would be invalid. In a disposable test database, use the existing controlled transaction-failure tests to locate the rollback boundary; do not damage the retained evidence database. Read the first runtime failure and explain how service startup latency consumed a lease, then identify the readiness barrier that made the scenario reproducible.

## Interview questions

1. Why can a lock alone fail to prevent a paused former holder from writing?
2. What extra guarantee does a resource-enforced fence provide, and when does that guarantee begin?
3. Why must allocating a new fence be durable before returning its grant?
4. Why is returning an old immutable receipt safe while accepting a fresh old-fence operation is unsafe?
5. Which properties rely on intact durable state and trusted local file ownership?

Support answers with a source location and a test or real runtime observation. These exercises remain pending until the learner performs and reviews them.

Reserved independent challenge, **not implemented**: **Add bounded acquisition
waiting with explicit fairness and cancellation semantics.** Define fairness,
queue limits, timeout races and cancellation outcomes independently before coding.
No personal completion box should be marked until that work is genuinely verified.
