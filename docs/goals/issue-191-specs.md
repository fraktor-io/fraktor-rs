# Goal G0issue191: DeadLetterSuspensionSpec and DeadLetterSupressionSpec

English | [日本語](issue-191-specs.ja.md)

Status: **green** (2 nodes). 1 case in `DeadLetterSuspensionSpec` and 2 cases in `DeadLetterSupressionSpec` were ported and all pass, with 0 exclusions.

[Issue #191](https://github.com/fraktor-io/fraktor-rs/issues/191). Upstream is Pekko v2.0.0 (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`). Implemented without TAKT. The design is in [docs/design/issue-191-specs.md](../design/issue-191-specs.md), with independent design review findings (3 high, 8 medium, 8 low) and re-review findings (7 low) recorded in sections 9 and 10 of that document.

## Target Nodes

| id | Rust | Upstream cases | Status |
|:---|:---|---:|:---|
| `actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSuspensionSpec.scala` | `crates/actor/bundle/tests/dead_letter_suspension_spec.rs` | 1 | green (1/1/1) |
| `actor-tests/src/test/scala/org/apache/pekko/actor/DeadLetterSupressionSpec.scala` | `crates/actor/bundle/tests/dead_letter_supression_spec.rs` | 2 | green (2/2/2) |

Case counts were counted directly from the v2.0.0 upstream files rather than using ledger approximations (`SupressionSpec` was erroneously listed as 0).

`ConsistencySpec` is excluded from this goal. Because fraktor's `ActorSystem` is `!Send` and cannot drive one system across multiple threads, it cannot satisfy the green condition of actors executing concurrently on two or more threads. By owner decision, it was removed from #191, left unported, split into [Issue #235](https://github.com/fraktor-io/fraktor-rs/issues/235), and sequenced after multi-threaded executor design ([Issue #234](https://github.com/fraktor-io/fraktor-rs/issues/234)). The `ConsistencySpec` ledger node remains `unported`. Full rationale is in design section 1.

## What changed

All changes are in `crates/actor/bundle` and `crates/actor-testkit/bundle`, following the invariants in design section 3 (delivery D1 through D7, listener L1 through L7):

- Dead letter types (new): `DeadLetter`, `SuppressedDeadLetter`, `Dropped`, `AllDeadLetters` (channel marker and `AnyDeadLetter` view), suppression marker trait `DeadLetterSuppression`, `DeadLetterSettings`, and `DeadLetterLogLimit`.
- Routing (new): `DeadLettersShared` holds the suppression set (`BTreeSet<TypeId>`, `no_std`) and a weak reference to the event bus, routing undeliverable envelopes, messages sent directly to `deadLetters`, and unresolved selections according to design rules. Under D7, `DeadLetter` envelopes addressed to a stopped actor are dropped rather than published to the bus (matching upstream `Mailboxes.scala` lines 69-71).
- Listener (new): `DeadLetterListener` logs messages matching upstream `DeadLetterListener.scala` wording (including `PrettyDuration` formatting, resume wording, and strict deadline comparison), suspends at the limit, and resumes with reset counters after the suspension period. State is held in `Arc<spin::Mutex<...>>` to cross `Send + Sync` boundaries.
- `ActorSelection` (new): sends envelopes and resolves to both actor cells and function refs at delivery time. Captures the shared boundary and target path at creation so `tell` does not borrow the executor.
- Executor and `ActorSystem`: the `deadLetters` handler publishes to the bus through shared state; envelopes with no cell and leftover stash/queue entries are wrapped in `DeadLetter` and sent to `deadLetters`. `ActorSystem` declares the 4 dead letter classes as subtypes of `AllDeadLetters` and adds `register_dead_letter_suppression`, `start_dead_letter_listener`, and `actor_selection`.
- Testkit: added `EventFilter::info()` and `.start(prefix)` (Info-level prefix matching).

Unchanged:

- Existing public API signatures; only new types and methods were added.
- `ConsistencySpec` ledger node and test file (not created).

Out of scope (recorded in design section 6):

- When configured with `Unlimited` and a stopped Info subscriber, a dead letter cycle path remains outside D7.
- Suppression during shutdown is not ported (outside upstream `DeadLetterSupressionSpec`).

## Quint

Because `DeadLetterListener` counting involves state transitions, it was specified and checked in Quint:

| Spec | Modeled elements | Invariants |
|:---|:---|:---|
| `crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt` | Mode (`Logging`/`Suspended`), count, time, deadline, limit, and suspension duration (initialized as state variables via `initWith` because `const` triggers QNT500 in CI) | `countIsUnsuppressedSeen` (L1), `noLogWhileSuspended` (L2), `suspendAtLimit` (L3), `resumeResetsCount` (L4), `deadlineIsStrict` (L5) |

Check results (quint 0.32.0 via `scripts/quint-check-specs.sh`):

| Command | Result |
|:---|:---|
| `quint typecheck crates/actor/kernel/specs/interface/dead_letter_listener_contract.qnt` | Passed |
| `quint test` (`limit4Test`, `limit1Test`, `limit2shortTest`, `unlimitedTest`) | 4 passed |
| `quint run --invariant=invariant --max-steps=20 --max-samples=10000` | No violation found |

Negative controls confirmed the invariants catch violations: 5 broken modules in `docs/design/specs/dead_letter_listener_test.qnt` each pass `.expect(not(<invariant>))` (`quint verify` was not used because it requires Apalache):

| Module | Mutation | Caught invariant |
|:---|:---|:---|
| `bugNoReset` | Does not reset count to 0 on resume | `resumeResetsCount` |
| `bugCountsSuppressed` | Counts suppressed arrivals | `countIsUnsuppressedSeen` |
| `bugLogsWhileSuspended` | Logs while suspended | `noLogWhileSuspended` |
| `bugResumeAtDeadline` | Resumes at exact deadline (`>=`) | `deadlineIsStrict` |
| `bugOffByOneNotLogged` | Off-by-one in suppressed log count | Resume message count expression |

## PBT properties

In `crates/actor/bundle/tests/dead_letter_routing_property_test.rs` with no new dependencies (SplitMix64, 24 fixed seeds, 40 steps each):

| Property | Description |
|:---|:---|
| Routing model | Sequences mixing cell presence, target kind (normal, `deadLetters`, selection), and suppression produce dead letter kinds and counts on the bus matching the model |
| Listener core model | Sequences of limits, durations, and arrivals produce logging, resume, and counter reset behavior matching the model |

## Test-first and red evidence

Tests were placed before production code (`675361e`, production code unchanged):

| Command | Result |
|:---|:---|
| `cargo test -p fraktor-actor --test dead_letter_supression_spec` | Compile-red (`DeadLetter` and related types missing) |
| `cargo test -p fraktor-actor --test dead_letter_suspension_spec` | Compile-red (`EventFilter::info` missing) |

## Verification (local)

| Command | Result |
|:---|:---|
| `cargo test -p fraktor-actor --test dead_letter_supression_spec` | 2 passed |
| `cargo test -p fraktor-actor --test dead_letter_suspension_spec` | 1 passed |
| `cargo test -p fraktor-actor --test dead_letter_routing_property_test` | 9 passed (2 model tests and 7 review regression tests) |
| `cargo test -p fraktor-actor --lib` | 542 passed / 0 failed (including 3 review regression tests) |
| `cargo test --workspace` | All suites passed with 0 failures |
| `cargo clippy --workspace --all-targets -- -D warnings` | Passed |
| `cargo fmt --check` | Passed (stable; nightly rustfmt differs on existing files and was not used) |
| `scripts/quint-check-specs.sh` | All 6 specs passed (including this spec) |
| syn checker (`crates/actor/bundle`, `crates/actor-testkit/bundle`) | 0 violations, 0 suppressions |
| `npm run check:aislop` | Matches accepted baseline |
| Ledger checks (`pekko_baseline.py check-ledger`, `check-refs`, `relocate_nodes.py check`, `report_ledger_1to1.py check`) | Passed |
| License header check (`license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv`) | Passed (903 files, 0 missing, 0 errors); matches regenerated origin manifest |

## Merging main and license headers (2026-11-26)

Merged `main` including PR #215 (license headers, `ab8a616`); conflicts resolved cleanly while preserving both sets of changes. Applied `Apache-2.0` headers with upstream sources to 13 new files to match the new CI header check (`tools/license-headers/license_headers.py --apply --kind pekko --source <upstream>`). Updated `DeadLetterListener` to reuse `PrettyDurationInput` landed on `main` in #186 and removed the custom formatter.

- `crates/actor/bundle/tests/dead_letter_routing_property_test.rs` is original work. It was initially classified as self-authored/pending with no header, but per the 2026-11-26 policy, all newly added files (including original ones) carry `Apache-2.0`; `pending` applies only to existing files with undetermined origin. Added the `Apache-2.0` header and declared original authorship in the PR body.
- Fixed `tools/license-headers/classify_file_origin.py`, which was marking new crate files as `pending` instead of `needs-review` / `Apache-2.0` (batch decision 2), preserving markers across regenerations, and added 4 tests. Addressed CodeRabbit feedback on preservation conditions and history lookup path, adding 1 more test.
- Re-merged `main` (`a1761c6`) after PR #229 landed, regenerating the origin manifest from the union of both parents and confirming the diff was only the 1 PBT row.
- Added missing headers to 10 new files from #188 (`ImmutableIntMap` and `TokenBucket` implementation and tests) that landed on `main` without headers so the check passes.
- Regenerated the header on `actor_system_value.rs` after merged `Mirrors` references expanded its upstream attribution.
