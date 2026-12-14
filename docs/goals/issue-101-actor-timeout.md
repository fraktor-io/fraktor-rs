# Goal G0issue101: classic ActorTimeoutSpec

English | [日本語](issue-101-actor-timeout.ja.md)

[Issue #101](https://github.com/fraktor-io/fraktor-rs/issues/101) targets classic `ask` from Pekko v1.7.1. Upstream creates a real actor with `Props.empty`, sends `"hallo"`, and verifies that because no reply is sent, `AskTimeoutException` is raised at the deadline configured on the ask. The ask is given 200 ms, and the caller's wait is given an additional 500 ms of headroom. Warning muting is part of the fixture configuration. [Pekko v1.7.1 upstream](https://github.com/apache/pekko/blob/9a54d1294c3ac7821bbed3c940769c3d5027d1ff/actor-tests/src/test/scala/org/apache/pekko/actor/ActorTimeoutSpec.scala#L25-L46)

## Target Nodes

| id | Rust integration test | Upstream case count |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorTimeoutSpec.scala` | `crates/fraktor-actor/tests/actor_timeout_spec.rs` | 2 |

The upstream case names are `use implicitly supplied timeout` and `use explicitly supplied timeout`. The former exercises receiving the fixture's default timeout; the latter exercises passing an explicit timeout from the caller. Exclusions: 0. In the ledger, `extends-pekko-spec` and `pekko-spec` are satisfied by G0b, and `event-filter` by G0d.

## write_scope

- The target integration test and the classic `ask` deadline handling required to make it pass.
- The target node's ledger fields and this goal document.

The subsequent verification owner does not edit Rust production or test code, and stops and reports if any upstream violation is found. The ledger does not need rewriting if it matches actual measurements. PR/issue operations and final CI/merge are outside that role's scope.

## Independent Cross-Check of Upstream and Execution Path

The full text of `ActorTimeoutSpec.scala` at Pekko v1.7.1 commit `9a54d1294c3ac7821bbed3c940769c3d5027d1ff` was cross-checked against the integrated code at commit `0cbb76cd1169d1fc753a4dba7d76a355bb61d326`.

| Upstream | Rust entry point | Directly observed contract |
|:---|:---|:---|
| L34–39 `use implicitly supplied timeout` | `TimeoutFixture::ask` → `ActorRef::ask_with_timeout` | Uses the fixture's deadline; verifies real delivery, no reply, and ask-specific timeout |
| L41–45 `use explicitly supplied timeout` | Caller creates `explicit_timeout` → `ActorRef::ask_with_timeout` | Uses the caller's explicit deadline; verifies the same contract |

The corresponding [Rust tests](../../crates/fraktor-actor/tests/actor_timeout_spec.rs) have 2 cases and 0 exclusions. `NonReplyingActor::receive` records receipt of `"hallo"` in an `AtomicBool` and sends no reply. Asserting the receipt flag prevents an undelivered timeout path from passing as a false positive.

The fixture creates 200 ms and 500 ms individually through `FraktorSpec::test_kit_settings()`'s `dilated`. Because the current time factor in [TestKitSettings](../../crates/fraktor-testkit/src/test_kit_extension/test_kit_settings.rs) is 1.0, the ask deadline is 200 ms and the caller's wait limit is 200 + 500 = 700 ms. The 500 ms is wait headroom and is not added to the ask deadline. The fixture-owned 200 ms is this test's default and is distinct from `TestKitSettings`'s general default timeout (5 seconds).

The [ask implementation](../../crates/fraktor-actor/src/adaptor/ask_future.rs) computes the deadline at send time in `ask_with_timeout`, and `start_ask` stores it in shared `AskState` before delivering via `tell`. `try_await_result` computes a separate wait limit. `AskState::outcome_at` finalizes an incomplete ask as failed once its deadline is reached. `result_for_wait` returns whichever deadline expired first as `AskError::AskTimedOut` or `AskError::WaitTimedOut`, even if a single driver step crosses both deadlines.

[FraktorSpec](../../crates/fraktor-testkit/src/fraktorspec/fraktor_spec.rs) calls `attach_wait_driver` when creating the system. The [wait driver](../../crates/fraktor-actor/src/adaptor/ask_driver.rs) uses the same shard key as the destination and runs the actor via `try_await_result` → `drive_until` → `WeakActorSystem::run_one` → executor `deliver`. Compared to upstream's background dispatcher, this port drives the system from the waiting thread; it does not simply sleep without delivering messages.

Result-type assertions in both tests accept only `Err(AskError::AskTimedOut)` and reject both successful replies and `WaitTimedOut`. Assertions also verify that elapsed time is at least the configured ask deadline. Per-test elapsed times were not recorded; the execution time shown below is the total reported for the target test binary and is not an upper-bound guarantee against environment latency.

Upstream's warning mute is a fixture setting, not a case asserting warning counts. Rust likewise registers `EventFilter::warning()`, terminating the system and clearing the filter in the fixture's `Drop`. Upstream's message pattern and Rust's warning filter are not identical filters, but warning content and count are not used as success conditions for `ask`.

The legacy `ActorRef::ask` API sends without a deadline, and `AskFuture::await_result` retains the entry point that returns a reply or panics on wait timeout. Actor regressions include tests for `pipe_to` reply delivery, receiving replies with the existing `await_result`, and wait timeout when no reply arrives.

## Evidence from Initial Failure and Isolated Candidates

| Evidence | Confirmed details |
|:---|:---|
| `accepted-test-only.rs`, `first-source-equivalent-cargo.log`, `test-report.md` | Attempted to run the 2 upstream-equivalent cases before production edits; failed to compile due to missing `AskError`, `ask_with_timeout`, and `try_await_result`. 4 diagnostics, exit code 101, 0 tests executed (not 2 runtime failures). |
| `verify-red.json` | `classification: expected_compile_error`, `red_recorded: true`, `green_recorded: false`, `original_cases: null`, `passed: null`, `excluded: 0`. Confirmed 2 cases from upstream's two `in` blocks and actual tests without modifying machine classification. |
| `legacy-ask.log` | Separate auxiliary experiment on legacy API: `delivered=true`, `elapsed=701.4975ms`, `wait_limit=700ms`, panic on caller wait limit, `future_completed=false`. Not a passing verification of the ask-specific 200 ms deadline. |
| `candidate-edge.log` | 2 of 3 auxiliary cases passed on the initial candidate, 1 failed. Recorded misclassification returning `Err(AskTimedOut)` by prioritizing the ask deadline over a shorter wait limit when a single driver step crossed both deadlines. |
| `candidate-fixed-edge.log` | Both upstream cases and all 3 auxiliary cases passed on the fixed candidate. Auxiliary cases verified preserving pre-deadline replies, separating short waits from delayed replies, and classifying whichever deadline expired first when a single step crossed both. |

The accepted compile-red is the upstream-equivalent version from run `20261122-152852-github-issue-101-https-github-8ctk3b`. An earlier non-equivalent diff using `EchoActor` and reply success was rejected and stopped with no production diff, and is tracked separately.

## Negative Control: Disabling the Deadline

| Run target and log | Shared observation | Reported exit code |
|:---|:---|---:|
| Isolated candidate: `candidate-no-deadline-control.log` / Isolated checkout of integrated commit: `no-deadline-0cbb76c.log` | Disabling only the ask deadline causes both upstream cases to fail with `Err(WaitTimedOut)`, reported duration 0.70s | 101 each |

On the integrated commit, restoring the deadline caused the same 2 cases to pass again with exit code 0.

## Verification Results and Reproduction Commands

Target commit: `0cbb76cd1169d1fc753a4dba7d76a355bb61d326`. Saved evidence from an isolated checkout was compared with independent execution in the same HEAD working tree on 2026-11-23 (JST), with no changes to Rust production or test files in the working tree.

| Command | Shared observation | Isolated checkout of integrated commit: log / reported exit | Working tree: log / measured exit |
|:---|:---|:---|:---|
| `cargo test -p fraktor-actor --test actor_timeout_spec` | 2 passed, 0 failed, 0 ignored, 0 filtered out, reported duration 0.20s | `target-0cbb76c.log` / 0 | `target-current.log` / 0 |
| `cargo test -p fraktor-actor` | 249 passed total, 0 failed, 0 ignored, 0 filtered out | `actor-0cbb76c.log` / 0 | `actor-current.log` / 0 |
| `cargo test -p fraktor-testkit` | 61 passed total, 0 failed, 0 ignored, 0 filtered out | `testkit-0cbb76c.log` / 0 | `testkit-current.log` / 0 |

| Working tree command | Exit code | Measured result |
|:---|---:|:---|
| `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0issue101` | 0 | 1 target node, `needs` closure OK |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0issue101` | 0 | 1 node, 1 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0a` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0b` | 0 | 4 nodes, 4 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0c` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0d` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0e` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0f` | 0 | 2 nodes, 2 green, complete |
| `git diff --check` | 0 | No whitespace errors in diff |

After `needs` and each `rollup` initially exited 2 because temporary file creation in the default `uv` cache was denied, they were re-run with `UV_CACHE_DIR=.fraktor-state/issue101-uv-cache`. The table above shows the re-run results; neither the ledger nor verification logic was modified.

The 2 target cases are included in the actor regression count and are not double-counted. Auxiliary probes, `needs`, and `rollup` are not added to the upstream case count. The target ledger node's `status: green`, `cases.total/ported/passing: 2`, `excluded: []`, `rust.crate: fraktor-actor`, `rust.test_file: crates/fraktor-actor/tests/actor_timeout_spec.rs`, and `goal: G0issue101` matched measurements and were kept. Other nodes and capability definitions were not modified.

## Evidence Sources and Verification Limits

Historical evidence is stored in the designated evidence archive files, and working-tree evidence is stored in the run's Report Directory. Exit codes for the latter are recorded in `cargo-current-results.json`, `ledger-current-results.json` / `ledger-current-retry-results.json`, and `diff-check-current-results.json`; initial and retry logs for `needs` and each `rollup` correspond to `needs-current.log` / `needs-current-retry.log` and `rollup-<goal>-current.log` / `rollup-<goal>-current-retry.log`, and the diff check corresponds to `diff-check-current.log`.

Historical exit codes (saved report for initial compile-red; user reports for the negative control and isolated checkout of the integrated commit), the sequence of disabling and restoring the deadline, the accepted run identifier, the explanation of automatic counting returning `null` due to the outer `must`, and the rejection/stop history of earlier diffs are distinguished from facts independently verified from raw logs. No new negative controls or auxiliary probes were executed.

## Regressions Verified During PR Review

For deadline-bounded `ask`, shared state records the acceptance timestamp of the first reply. If a reply arrives after the caller's wait limit expires but before the ask deadline, that wait returns `WaitTimedOut`, and a subsequent wait can retrieve the stored reply. The existing `ask` without a deadline preserves its original reply handling.

Additional unit tests verify both retrieving that reply and using an explicit value different from 200 ms. Hardcoding the implementation deadline to 200 ms caused the latter test to fail with `WaitTimedOut`. The ledger records 2 upstream-equivalent cases and 0 exclusions.

A unit test passing `Duration::MAX` panicked during deadline calculation before the fix. An ask deadline that cannot be represented as an `Instant` does not expire within the clock's representable range, while the caller's wait limit still applies. After the fix, the message was delivered to the real actor, the first wait timed out, and the next wait retrieved the reply.
