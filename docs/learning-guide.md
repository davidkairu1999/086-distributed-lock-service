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

Reserved independent challenge, **not implemented**: **Add bounded acquisition
waiting with explicit fairness and cancellation semantics.** Define fairness,
queue limits, timeout races and cancellation outcomes independently before coding.
No personal completion box should be marked until that work is genuinely verified.
