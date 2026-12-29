# Goal G0issue180: testkit CoronerSpec, AbstractSpec, TestLatch, and receiveWhile

English | [日本語](issue-180-testkit-latch-and-coroner.ja.md)

Status: **green** (2 nodes). For `CoronerSpec`, 2 of 4 cases were ported and 2 were excluded with owner approval. `AbstractSpec` is marked green as a fixture. `PekkoSpecSpec` was split out to [#210](https://github.com/fraktor-io/fraktor-rs/issues/210) and is not part of this PR.

[Issue #180](https://github.com/fraktor-io/fraktor-rs/issues/180) (parent [#179](https://github.com/fraktor-io/fraktor-rs/issues/179)). Upstream is Pekko v2.0.0 (commit `9fbd2283b1cf701c90a1223bf621942c191db61f`). Implemented without TAKT.

This document records the design as of near-completion of the implementation (following the 2026-11-25 process change under which independent design review runs after implementation). Fixes were applied for 12 findings from the independent design review (against `95719005`) and 5 findings from Devin. Changes and per-finding dispositions are in "Review finding dispositions (Fix 1)" below.

## Target Nodes

| id | Rust | Upstream cases | Status |
|:---|:---|---:|:---|
| `testkit/src/test/scala/org/apache/pekko/testkit/CoronerSpec.scala` | `crates/actor-testkit/bundle/tests/coroner_spec.rs` | 4 | green (4/2/2, 2 excluded) |
| `testkit/src/test/scala/org/apache/pekko/testkit/AbstractSpec.scala` | none | 0 | green (fixture, 0/0/0) |

Case counts were counted directly from the v2.0.0 upstream sources rather than using ledger approximations.

- `CoronerSpec` (154 lines): 4 `in` blocks under `"A Coroner" must {` (L37, L47, L56, L68).
- `AbstractSpec` (21 lines): body is a single line `abstract class AbstractSpec extends AnyWordSpecLike with Matchers with BeforeAndAfterEach` with 0 cases. Its comment reads "we could migrate PekkoSpec to extend this". In v2.0.0, only `actor-tests/.../actor/ProviderSelectionSpec.scala` extends it, and that spec uses neither `beforeEach` nor `afterEach` (`git grep -n AbstractSpec v2.0.0` matches only those 2 files). It is purely a base trait for other tests.
- `PekkoSpecSpec` (115 lines, 4 cases) was counted, but is outside this PR's scope.

## Decision record

- **Scope**: 3 of the 4 cases in `PekkoSpecSpec` depend on features not yet in `kernel` (unhandled message notifications, root guardian and system termination hooks, and `DeadLetter` events). Scope was split into #207, #208, #209, and #210. Remaining in #180 are `CoronerSpec`, `AbstractSpec`, and TestKit capabilities (`TestLatch`, `receiveWhile`, and `awaitCond` used by "terminate all actors").
- **2 excluded cases in `CoronerSpec`**: The 2 cases relying on JVM-only mechanisms (thread count reporting and deadlock reporting) were approved for exclusion by the owner (`j5ik2o`), with the instruction to approve as excluded and add replacement tests. The ledger's `cases.excluded` fields `approved_by: j5ik2o` and `approved_at: 2026-11-25` record this approval. OS-specific thread counting and custom owner-tracking locks were not adopted.
- **Marking `AbstractSpec` as a fixture**: Approved as policy by the owner (`j5ik2o`) on 2026-11-25 (classify as fixture and green, excluded from the denominator). The ledger entry follows the precedent of `testkit/src/test/scala/org/apache/pekko/testkit/PekkoSpec.scala` (`kind: fixture`, `green`, `0/0/0`). Because the ledger schema has no approval field for fixtures, approval is recorded here (matching the `PekkoSpec` precedent in `docs/goals/g0b-testkit-seed.md`). Rust's `#[test]` and `assert!` fulfill `AbstractSpec`'s role (`WordSpec`, `Matchers`, `BeforeAndAfterEach`), so `rust.crate` and `rust.test_file` are `null`.

## What changes and what does not

Changed (all in `crates/actor-testkit/bundle`, a `std` test crate, not `kernel`):

- `test_kit::TestLatch` (new): countdown latch with `new(count, settings)`, `count_down`, `is_open`, `open`, `reset`, `ready(&ActorSystem, max)`, and `DEFAULT_TIMEOUT`. Clones share the count and the timestamp when the count reached 0 under the same lock. Implements `Send + Sync` so it can be moved into `Props::new` factories.
- `test_kit::ReceiveWhile` (new): limits for `receive_while` (`max`, `idle`, `messages`). Defaults match Pekko (no `max` uses remaining `within` time or dilated single-expect default; no `idle` is unbounded; no `messages` is unbounded).
- Added `receive_while(limits, pick)` to `TestKit`, `TestProbe`, and `FraktorSpec`. `pick` is `FnMut(&Message) -> Option<T>`, representing Pekko's partial function (`None` means undefined).
- Added `await_cond(condition, max)` to `TestKit` and `FraktorSpec` (previously only on `TestProbe`).
- `coroner` module (new): `watch(duration, title, out)`, `print_report(title, out)`, `WatchHandle` (`cancel`, `ready`, `result`), and `DEFAULT_START_AND_STOP_DURATION`.
- Internal: `TestKitBase::receive_while`, `remaining_or_default`, and `TestActor::put_back` (pushes a rejected message back to the front of the queue).

Unchanged:

- `fraktor-actor` (`kernel` and `adaptor`) is untouched; `kernel` remains `no_std`.
- Existing public API signatures and behavior; only new types and methods were added.
- `PekkoSpecSpec` test file (deferred to #210).

Out of scope:

- `displayThreadCounts` and `startAndStopDuration` parameters on `watch` (thread counts belong to an excluded case, and no test uses the duration parameter).
- The "All threads:" and "Deadlocks found for ..." sections, VM start time, and heap usage in Pekko's report, which are unavailable in the Rust standard library.

## Public API impact

Additive only; nothing was broken and `cargo test --workspace` passes. Follow-up issues (#197 through #204 and #210) can use these APIs **when waiting from the test thread**:

```rust
let latch = TestLatch::new(1, spec.test_kit_settings());
let opener = latch.clone(); // pass to an actor or thread
latch.ready(spec.system(), Duration::from_secs(2));

let got = probe.receive_while(ReceiveWhile::new().max(Duration::from_secs(3)).messages(3), |m| {
  m.downcast_ref::<String>().cloned()
});

let system = spec.system().downgrade();
spec.terminate();
spec.await_cond(|| refs.iter().all(|r| system.is_actor_terminated(r)), Duration::from_secs(2));
```

In `ledger/capabilities.yaml`, `provided_by` for `test-latch` and `receive-while` was set to `G0issue180`. Because `G0issue180` is green, `check_needs.py` treats both capabilities as satisfied. `await-cond` was already provided by `G0issue121`.

Neither node in `G0issue180` (`CoronerSpec`, `AbstractSpec`) uses these two capabilities, so `check_needs.py --goal G0issue180` does not exercise them. Evidence that the capabilities work comes from unit tests:

- `test-latch`: all tests in `crates/actor-testkit/bundle/src/test_kit/test_latch_test.rs` (property P1, opening from an actor or another thread, deadlines, time factor, opening after deadline, terminated systems).
- `receive-while`: `receive_while_*` in `crates/actor-testkit/bundle/src/test_kit/test_kit_value_test.rs` (including property P2), `receive_while_takes_the_messages_of_the_probe` in `test_probe_test.rs`, and `receive_while_reads_the_test_actor_of_the_spec` in `fraktor_spec_test.rs`.

Two constraints apply to these capabilities and are tracked in follow-up issues (#197, #200, #201):

- `ready` must be called from the test thread. It cannot wait inside an actor or supervision decision because the test thread drives the system (upstream `SupervisorHierarchySpec` L839, `ActorSystemSpec` L110, and `BalancingSpec` L46 use it that way).
- `ready` signals timeouts via panic. To assert a timeout and continue, wrap it in `catch_unwind` (as in `ready_fails_with_the_max_and_the_time_factor_when_the_latch_stays_closed`), which corresponds to upstream `intercept[TimeoutException]` in `ReceiveTimeoutSpec` L139 and L176. A `Result`-returning variant was not added.

## Invariants preserved

`TestLatch`:

- Count stays in `0..=count`. `count_down` saturates at 0, `open` sets 0, and `reset` restores `count`.
- `is_open` is true if and only if count is 0.
- Count is 0 if and only if an "opened at" timestamp is recorded. `reset` clears the timestamp. Calling `count_down` or `open` while already at 0 preserves the original timestamp.
- `ready` returns normally only if the latch opened on or before the deadline (dilated `max`). If it did not open in time, or opened only after the deadline (for instance, at the end of a dispatch that crossed the deadline), it fails with `Timeout of <max> with time factor of <factor>`.
- `ready` checks the latch first and returns immediately if already open, including on a terminated system.

`receive_while`:

- Messages are never lost or reordered. Concatenating the collected messages with those remaining in the queue equals the arrival order.
- Only messages accepted by `pick` are collected, and never more than `messages`.
- A rejected message is pushed back to the front of the queue.
- After completion, `last_message` holds the last collected message, or is empty if none were collected. With `messages(0)`, it returns before waiting and preserves the previous `last_message` (matching Pekko).
- After completion, the wait is recorded as a no-message wait (matching Pekko's `lastWasNoMsg = true`).

Coroner `WatchHandle`:

- The outcome is decided by whichever of `cancel` or expiration occurs first, and never changes afterward.
- A report is written only on expiration. A cancelled watch writes nothing.
- By the time the watch thread exits, if expired, it has finished attempting to write the report. If writing fails mid-report, it stops writing the rest and exits (still counted as attempted).
- `cancel` can be called any number of times from any thread. After deciding the outcome, it waits for the watch thread to finish unless the start-and-stop duration elapses first. When it returns after observing completion, the thread has definitely finished.

## State transitions and Quint

`TestLatch`, `receive_while`, and `WatchHandle` all have state transitions, and `WatchHandle` also has a two-thread race. Each was modeled in Quint under `crates/actor-testkit/bundle/specs/` and checked against the invariants above.

| Spec | Modeled elements | Invariants (combined into `invariant`) |
|:---|:---|:---|
| `test_latch.qnt` | Count (`0..=3`), opened timestamp, `countDown`/`openLatch`/`reset` (including while waiting), waiter (`Idle`, `Waiting`, `Returned`, `TimedOut`), deadline, clock (including dispatch crossing the deadline) | `counterInRange`, `countDownSaturates`, `openMeansZero`, `resetRestoresCount`, `openedAtMatchesCounter`, `returnedOnlyWhenOpenedInTime`, `timedOutOnlyWhenNotOpenedInTime` |
| `receive_while.qnt` | Queue, arrivals, limit (none or `0..=3`), prior `last`, accepting items, hitting limit, putting back rejected items, timeout | `nothingLostOrReordered`, `pickedOnlyAccepted`, `withinLimit`, `lastIsLastPicked` |
| `watch_handle.qnt` | Outcome (`Pending`, `Cancelled`, `Expired`), start, cancel request and return (observed finish or timeout, up to 3 calls), expire, report (not tried, succeeded, failed), finish | `outcomeNeverChanges`, `reportOnlyWhenExpired`, `cancelledWritesNothing`, `finishedConsistent`, `cancelDecides`, `cancelWaitsForFinish` |

The waiter in `test_latch.qnt` matches the implementation loop order: read the clock (`readClock`), then read the opened timestamp under the lock and decide (`readLatchAndDecide`). Other operations and time passage can interleave between the two reads. Fix 2 added `noTimeoutWhenOpenedInTime` (never time out if actually opened by the deadline at decision time) and `noWaitingAfterLateOpening` (do not keep waiting after observing a late opening). The invariants express the relationship between decision, read time, deadline, and current time independently from the decision logic.

Check results (quint 0.32.0):

| Command | Result |
|:---|:---|
| `quint test test_latch.qnt` | 6 passed (after Fix 2) |
| `quint test receive_while.qnt` | 4 passed |
| `quint test watch_handle.qnt` | 6 passed |
| `quint run <each spec> --invariant=invariant --max-steps=30 --max-samples=20000` | `[ok] No violation found` for all 3 |

Negative controls confirmed that the invariants catch real bugs: 11 intentionally broken copies were run with the same `quint run` command and all 11 produced `[violation]`. In Fix 2, 2 more broken copies of `test_latch` were tested (the last two entries below), and both produced `[violation]`.

| Spec | Mutation |
|:---|:---|
| `test_latch` | `reset` opens the latch (design review M3); `countDown` does not saturate at 0; returns based on count alone without checking opened timestamp; `reset` does not clear opened timestamp; keeps waiting after observing late opening (re-review N3); reads opened timestamp before clock (order in `5c6f69b`) |
| `receive_while` | Drops rejected message instead of putting it back; clears `last` on limit 0; ignores limit |
| `watch_handle` | `cancel` overwrites expired outcome; `cancel` returns as finished without waiting; exits without attempting report; `expire` does not check `Pending` |

Quint checks were not yet wired into CI (CI lacked quint at the time) and were run manually when specs changed.

## PBT properties

Properties are checked exhaustively over bounded input domains (enumerating every input rather than random sampling) with no new dependencies and no exclusions.

| Property | Exhaustive input domain | Test |
|:---|:---|:---|
| P1: `is_open` is true if and only if the counter model (saturating `count_down`, `open` -> 0, `reset` -> `count`) is 0 | `count` in `0..=4`, all sequences of length `0..=5` over the 3 operations | `is_open_follows_the_counter_model_for_every_bounded_sequence` in `test_latch_test.rs` |
| P2: `receive_while` returns the accepted prefix up to the limit, leaves the rest in order, and sets `last_message` to the last collected item (or prior value for limit 0) | Queue length `0..=4`, values `0..=3` (accepting even values), limit none or `0..=4` | `receive_while_takes_the_accepted_prefix_and_keeps_the_rest_for_every_bounded_queue` in `test_kit_value_test.rs` |
| P3: Whichever of cancel or expiry occurs first, result `true` produces empty output, and `false` produces a complete report (starts with notice line, includes title and stack header, and Coroner thread finishes final flush) | All pairs of watch duration `0..=6 ms` and cancel delay `0..=6 ms` | `the_outcome_and_the_output_agree_whichever_of_cancel_and_expiry_comes_first` in `coroner_test.rs` |

Because P3 involves a timing race, which side wins can vary per run. The test counts both outcomes across all pairs and asserts that both sides occurred at least once (`6 ms` watch with `0 ms` delay usually cancels first; `0 ms` watch with `6 ms` delay usually expires first).

## Edge inputs

| Input | Handling | Test |
|:---|:---|:---|
| `TestLatch::new(0, ..)` | Initially open | P1 (`count` 0) |
| `count_down` on an open latch | Remains 0 | `counting_down_an_open_latch_keeps_it_open` |
| `ready` with `max` of 0 | Returns if open, fails if closed | Outside P1; guaranteed by checking latch first |
| Time factor of 3 | Wait duration scales by 3x | `ready_waits_for_the_dilated_max`, `receive_while_dilates_max` |
| Latch opens at the end of a dispatch crossing the deadline | Fails with timeout | `ready_fails_when_the_latch_opens_only_after_the_deadline` |
| `ready` called from inside an actor or supervision decision | Unsupported (call from test thread); tracked in follow-up issues | None (see "Public API impact") |
| Asserting timeout and continuing the test | Catch with `catch_unwind` | `ready_fails_with_the_max_and_the_time_factor_when_the_latch_stays_closed` |
| `reset` while waiting | Affects the waiter because count is shared (difference from upstream) | `resetDuringWaitClosesAgainTest` in `test_latch.qnt` |
| `count_down` from another thread | `ready` observes it within 10 ms | `ready_returns_when_another_thread_opens_the_latch` |
| `count_down` from inside an actor | `ready` drives the system so the actor can open the latch | `ready_runs_the_system_so_an_actor_can_open_the_latch` |
| `ready` on a terminated system | Returns immediately if open | `ready_returns_on_a_terminated_system_when_the_latch_is_open` |
| `messages(0)` | Collects nothing and preserves previous `last_message` | P2, `receive_while_with_a_limit_of_zero_keeps_the_previous_last_message` |
| Slow `pick` exceeding deadline | Continues draining queued messages (same as Pekko) | None (same mechanism as Pekko `receiveOne`) |
| Empty queue or first message rejected | Returns empty and leaves message queued | P2, `receive_while_with_no_match_returns_nothing_and_leaves_the_message_queued` |
| `idle` shorter than `max` | Stops when an idle gap exceeds `idle` | `receive_while_stops_when_idle_passes_between_messages` |
| No `max` inside `within` | Uses remaining `within` duration | `receive_while_without_max_uses_the_remaining_time_of_within` |
| 0 ms watch or immediate cancel | Per P3 | P3 |
| `cancel` after expiry | Outcome stays `false` | `cancelling_an_expired_watch_keeps_it_expired` |
| Repeated or multi-threaded `cancel` | Preserves first decided outcome | `repeatedCancelKeepsTheOutcomeTest` in `watch_handle.qnt` |
| Failing writer | `print_report` returns the first error | `print_report_returns_the_error_of_a_failing_output` |
| `result` with short `max` | Returns `false` if undecided | `result_of_a_running_watch_is_false_when_max_passes_first` |

## Differences from upstream

- In Pekko, `TestLatch` reads the time factor from an implicit `ActorSystem`. The port takes `TestKitSettings` because settings own the time factor, and `ready` takes `&ActorSystem` so it can drive actors while waiting (in Pekko, `Await.ready(latch, max)` runs while actors execute on dispatchers).
- `ready` is called from the test thread. In Pekko, actors and supervisors can also call `Await.ready`.
- `TestLatch::reset` resets the shared count in place. Pekko replaces the underlying `CountDownLatch`, so existing waiters continue waiting on the old latch. This causes two differences: (a) if another thread drops the count to 0 and immediately calls `reset`, a waiter in the port can miss it and time out (Pekko returns); (b) a subsequent `count_down` to 0 after `reset` unblocks an existing waiter in the port (Pekko does not).
- `TestLatch::ready` treats a latch opened after the deadline as timed out, recording and comparing the opening timestamp to match Pekko's `CountDownLatch.await`.
- `receive_one` inside `receive_while` caps the wait at the `within` deadline, whereas Pekko's `receiveOne` does not. When `max` exceeds `within`, the port returns earlier at the end of `within`. Draining already-queued messages even after the deadline matches Pekko (`receiveOne` calls `queue.pollFirst` even when remaining time is `<= 0`; `TestKit.scala` L788-796, L844-852).
- `receive_while` with `messages(0)` preserves the prior `last_message`, matching Pekko (initially it cleared it, then aligned).
- When Coroner `cancel` races with expiration, the port never writes a report if `cancel` wins. Pekko can write a report while still returning `true` if `cancel` wins between detecting expiry and calling `expired()` (`trySuccess(false)`). The port decides the outcome and whether to write under a single lock, making P3's "`true` implies empty output" a port-specific property.
- On write failure during a Coroner report, Pekko catches `NonFatal` and attempts to write "Error displaying Coroner's Report" plus stack trace. The port attempts to write `Error displaying Coroner's Report: <error>` on `print_report` failure and stops if that also fails. In both cases the thread attempts to flush before exiting.
- The Coroner report includes title, architecture, OS, available parallelism, and the reporting thread's name and backtrace (`Backtrace::force_capture`). JVM metadata, all-thread dumps, and deadlock sections are absent.

## Test-first and red evidence

Tests were placed before production code (`62e41bd`, production code unchanged):

| Command | Exit code | Result |
|:---|---:|:---|
| `cargo test -p fraktor-testkit --test coroner_spec` | 101 | E0432 (`fraktor_testkit::coroner` does not exist) |
| `cargo test -p fraktor-testkit --lib` | 101 | E0432 (`ReceiveWhile`) and E0599 (`receive_while`, `await_cond`), 16 compile errors |
| `verify_red.py` (`CoronerSpec` against a clean v2.0.0 clone) | 0 | `expected_compile_error`; ledger status set to `red` |

`verify_red.py` reported `original_cases` as `null` because it cannot reliably count WordSpec `must {` suites; cases were counted manually as above.

## Verification (local)

| Command | Result |
|:---|:---|
| `cargo test -p fraktor-testkit --test coroner_spec` | 2 passed |
| `cargo test -p fraktor-testkit --lib` | 84 passed (after Fix 1) |
| `cargo test --workspace` | 77 suites, 941 passed / 0 failed (after Fix 1) |
| `cargo clippy --workspace --all-targets -- -D warnings`, `cargo fmt --check` | Passed |
| syn-check (`crates/actor-testkit/bundle`) | 0 violations, 0 suppressions |
| `npm run check:aislop` | Matches accepted baseline |
| `verify_green.py --crate fraktor-testkit` | `all_pass: true` |
| `pekko_baseline.py check-ledger`, `check-refs`, `relocate_nodes.py check` | Passed |
| `report_ledger_1to1.py check` | Passed (added 2 nodes as `no-report` to undocumented list) |
| `check_needs.py --goal G0issue180`, `rollup.py --goal G0issue180` | needs closure OK, `{'green': 2}`, complete |

## Review finding dispositions (Fix 1)

Received an independent design review (by an independent `claude-opus-5-5` reviewer against `95719005`) and a Devin review (against `95719005`, 5 threads). Each finding was classified as fix, follow-up, or decline.

### Independent design review (12 findings)

| Finding | Disposition | Rationale and action |
|:---|:---|:---|
| 1. `ready` cannot be called from inside an actor or supervision decision | Follow-up (#197, #201); doc updated | Scoped "Public API impact" to waiting from the test thread and documented the constraint there, in "Differences from upstream", in "Edge inputs", and in `TestLatch` rustdoc |
| 2. `ready` timeout only panics | Follow-up (#200); doc updated | Documented `catch_unwind` usage as the capability scope (tested by `ready_fails_with_the_max_and_the_time_factor_when_the_latch_stays_closed`). A `Result` variant will be added if follow-ups require it |
| 3. `test_latch.qnt` lacks waiting/timeout and `readyOnlyWhenOpen` holds tautologically | Fix | Added waiter (`Idle`, `Waiting`, `Returned`, `TimedOut`), deadline, clock, and opened timestamp; `count` in `0..=3`; `reset` and `countDown` allowed while waiting. Added `resetRestoresCount`, `countDownSaturates`, and `openMeansZero`. Catches M3 (`reset` opening latch). Documented (a) and (b) in "Differences from upstream" |
| 4. `cancel` in `watch_handle.qnt` does not wait for `finish` | Fix | Split `cancel` into request and return (observed finish or timeout, up to 3 calls) and added `cancelWaitsForFinish`. Catches mutation returning without waiting |
| 5. Cancel/expiry race handling is stricter than upstream | Fix (documented as difference) | Recorded in "Differences from upstream" |
| 6. Write failure breaks "report fully written" invariant | Fix | Updated invariant to "finished attempting to write", added succeeded/failed report paths (`failedOutputStillFinishesTest`), and noted in "Differences from upstream" |
| 7. `messages(0)` `last_message` differs from upstream | Fix (aligned to Pekko) | Preserved `last_message` on limit 0. Added failing test first (`receive_while_with_a_limit_of_zero_keeps_the_previous_last_message`, left `None` / right `Some(5)`). Updated P2 and `receive_while.qnt` (prior `last`, limit none or `0..=3`) |
| 8. P3 did not verify both race outcomes occurred | Fix | Counted both outcomes and asserted each occurred at least once |
| 9. No node in the goal uses the `provided_by` capabilities | Fix (doc) | Listed the unit tests backing each capability and the two scope constraints under "Public API impact". Kept `provided_by: G0issue180` because this goal built and verified them; follow-up issues validate sufficiency at red |
| 10. Primary source of approvals | Confirmed | Owner approvals are recorded in "Decision record" and ledger `reason` fields as instructed |
| 11. State transitions missing Quint specs | Fix (via 3 and 4); declined for `await_cond` | Added TestLatch waiting/timeout and cancel waiting in 3 and 4. `await_cond` delegates to existing `TestKitBase::await_cond` without new transitions. `receive_one` shortening waits under `within` is covered by `timeOut` firing at any time |
| 12. Design written after implementation | Declined (recorded only) | Context is noted at the top; implementation was nearly complete when the 2026-11-25 process change took effect |

### Devin review (5 findings)

| Thread | Disposition | Rationale and action |
|:---|:---|:---|
| `test_kit_base.rs:237`: `receive_while` continues taking messages after deadline | Declined | Matches Pekko: `receiveWhile` calls `receiveOne((stop - now) min idle)` (`TestKit.scala` L795), and `receiveOne` calls `queue.pollFirst` even when remaining time is `<= 0` (L844-852). Documented in rustdoc |
| `test_latch.rs:98`: `ready` succeeds when latch opens after deadline | Fix | Recorded opened timestamp under the same lock as count; `ready` returns only if timestamp `<= deadline`; `reset` clears timestamp. Added failing test first (`ready_fails_when_the_latch_opens_only_after_the_deadline`) and added the same rule to `test_latch.qnt` |
| `test_latch.rs:74`: `count_down` after `reset` affects existing waiters | Fix (documented as contract) | Documented as (a) and (b) in `TestLatch` rustdoc and "Differences from upstream" |
| `test_kit_base.rs:251`: Limit 0 clears previous `last_message` | Fix | Same as independent design review finding 7 |
| `coroner_test.rs:154`: P3 does not verify report completion | Fix | Test writer records flushes; Coroner thread flushes after writing; P3 asserts flush completion, notice line, title, and stack header on expiration |

## Re-review finding dispositions (Fix 2)

The design re-review (against `5c6f69b`) confirmed findings 3, 4, 6, 7, and 8 were resolved, and accepted the two declined items (Quint for `await_cond` and Devin's `test_kit_base.rs:237`). Two minor items remained and both were fixed:

| Finding | Disposition | Rationale and action |
|:---|:---|:---|
| A. Invariant does not catch mutation N3 (continuing to wait after observing late opening) | Fix | Added `noWaitingAfterLateOpening` (`waiter == Waiting implies not(observed > deadline)`) to `test_latch.qnt`. Verified `[violation]` on mutation N3 under both `invariant` and this invariant alone |
| B. `ready` reads `opened_at` before reading the clock, leaving a window where opening just before the deadline times out | Fix | Confirmed red first by splitting the waiter into reading the clock and reading `opened_at` to decide, and adding `noTimeoutWhenOpenedInTime`. A copy matching `5c6f69b`'s order (`opened_at` first) hit `[violation]`. Reordered implementation and spec to read `now` first, then `opened_at`. With the fixed order, `quint run` finds no violations and `openedBetweenTheReadsJustBeforeTheDeadlineReturnsTest` passes in `quint test`. Because the window is nanoseconds wide in Rust with no clock injection hook, red evidence was captured via the Quint mutation |
