# Team routing implementation tasks

Proposed work for [team routing](team-routing.md). The examples and behavior in that proposal are the acceptance criteria. Each task should land with its own tests. Keep team mode unavailable to the server until the runtime, validation and operator views agree.

## 1. Establish the compatibility baseline

- [ ] **T1. Capture existing single-file behavior.** Add fixtures for nested routes, repeated selectors, `continue`, a root fallback and a receiver with two webhooks. Pin route IDs, group keys, webhook receiver names, notification keys, rendered configuration and CLI output. Restart against pre-change notification records and confirm no extra firing. Reuse the existing test harnesses in `src/dispatch/router/tests.rs`, `tests/amtool.rs` and `tests/end_to_end.rs`.
- [ ] **T2. Define team and receiver identities.** Add validated team IDs, explicit local and shared receiver resolution, and one canonical display format. Test equal local names, unknown references, reserved names, illegal separators and legacy names. Define the team-specific route ID prefix in `dispatch/router.rs`. Adding or renaming an unrelated team must leave existing keys unchanged. Depends on T1.

## 2. Build configuration and routing in parallel

- [ ] **T3. Discover configuration files.** Add a source loader in `src/config`. Keep filesystem discovery separate from YAML decoding. Carry each document's display path and base directory. Test deterministic order, empty and missing directories, incomplete teams, unreadable files, and rediscovery on reload. Depends on T2.
- [ ] **T4. Compile each file independently.** Reuse the route and webhook compilers. Preserve omitted settings for inheritance. Validate general fallback, team branches, shared references and global suppression settings. Include file and field paths in parse, selector, receiver and HTTP client errors. Exercise relative credentials, TLS files, invalid references, unsupported fields and secret redaction. Build the strict startup and offline validation path. Depends on T3.
- [ ] **T5. Evaluate every routing tree.** Adapt `Router::find` and the compiled root representation. Preserve branch order and sibling stopping within a team. Assert that zero matches produce exactly one general fallback and that a matched but muted branch prevents fallback. Cover runtime CEL errors, two identical trees, team order changes and all four rows of the proposal's delivery table. The CLI and server must use this same operation. Depends on T2.
- [ ] **T6. Select team versions on reload.** Build a testable selection step using the active declarations and newly compiled files. Keep the last working version of a broken team, skip a broken new team and apply a valid sibling edit in the same reload. Test consecutive failures, recovery, deleting a file versus a directory, and broken shared dependencies. Recompute unused receiver warnings across selected versions. No active state may change in this step. Depends on T4.

## 3. Integrate dispatch and operator views

- [ ] **T7. Connect routing to admission and notification.** Feed the combined targets into the existing route cache, group limit, dispatcher, notifier and history. Verify one stored alert, one inhibition observation, independent group timers, per-team resolutions, and two deliveries when two teams select one shared receiver. Test atomic rejection at capacity and the reload buffer count for a multi-team match. Depends on T4 and T5.
- [ ] **T8. Expose the result to operators.** Update `amtool check-config`, `amtool config routes test`, the status and receiver APIs, alert and group queries, and the UI. Show team ownership even for shared receivers. Test receiver regexes, general fallback, redacted effective YAML, retained and skipped teams, and separate expansion of groups with equal labels. Keep legacy output stable. Depends on T5 and T6.
- [ ] **T9. Activate team mode on startup and reload.** Use one candidate and the existing staged handoff in `src/pipeline.rs`. Exercise clean, partial and rejected reloads through HTTP and signals. Check response bodies, metrics and active versions. Test additions and removals, pending resolutions, unchanged-team deduplication, and submissions while an old webhook is blocked. Verify a shutdown during drain cannot start replacement timers. Depends on T6, T7 and T8.

## 4. Verify and roll out

- [ ] **T10. Measure fan-out and reload cost.** In `scripts/alertmanager_check.py` or a companion harness, compare one, ten and one hundred teams with the same labels. Separate cold submissions from refreshes and sparse matches from all-team matches. Record POST latency, group count, RSS before and during reload, queue wait and actual webhook counts. Bound the all-match fixture so that group count is intentional. Depends on T9.
- [ ] **T11. Ship examples, CI and migration instructions.** Add the proposal's working example alongside the existing single-file example. In CI run validation, route probes and a real two-team webhook test. Document ownership, secret paths, coordinated deployment, migration repeats and rollback. Run the Rust and UI suites, the embedded UI check and the existing Go single-file comparison. Depends on T9 and T10.

## Release check

Use local webhook recorders for the example. Send a critical checkout alert and confirm three calls, including two distinct group keys at the shared endpoint. Break the payments YAML while changing the platform receiver. Reload and confirm both the retained payments tree and the new platform tree handle a fresh alert. Repair payments and reload. Restart while the alert is firing, refresh it, and check for duplicate calls. Finally resolve it and check one resolution per group that still has a matching destination and firing history.
