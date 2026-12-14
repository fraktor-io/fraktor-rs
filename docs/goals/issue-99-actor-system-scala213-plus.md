# Goal G0issue99: ActorSystem terminates on scope exit

English | [日本語](issue-99-actor-system-scala213-plus.ja.md)

Ports 1 classic `ActorSystem` test case from Pekko v1.7.1. Upstream verifies that `whenTerminated.isCompleted` is true immediately after exiting `Using(ActorSystem())`. In Rust, the same timing is verified via `Drop` on a block-owned `ActorSystem`. [Issue #99](https://github.com/fraktor-io/fraktor-rs/issues/99) · [Pekko v1.7.1 upstream](https://github.com/apache/pekko/blob/9a54d1294c3ac7821bbed3c940769c3d5027d1ff/actor-tests/src/test/scala-2.13%2B/org/apache/pekko/actor/ActorSystemScala213PlusSpec.scala#L28-L35)

## Target Nodes

| id | Rust integration test | Actual case count |
|:---|:---|---:|
| `actor-tests/src/test/scala-2.13+/org/apache/pekko/actor/ActorSystemScala213PlusSpec.scala` | `crates/fraktor-actor/tests/actor_system_scala213_plus_spec.rs` | 1 |

Ledger capabilities `extends-pekko-spec`, `pekko-spec`, and `implicit-sender` are satisfied by G0b. The upstream test body does not use the system provided by those fixtures; it creates a new system inside `Using`. The Rust test likewise creates the observed system inside a block. Exclusions: 0.

## Observing Termination Immediately After Scope Exit

The test retains the `ChannelBoundary` used by the system and an `ActorRef` for sending messages to it. Inside the block, it verifies that a sent message is queued and the actor instance is still alive. Immediately after the block, it verifies that the actor instance was dropped and the queue was drained. It further verifies that sending through the same reference leaves the queue empty.

In the current implementation, `Drop` calls `terminate`, and `Executor::stop_all` synchronously closes the boundary, drops actor instances, and drains the queue. The test actor's destructor records whether it was dropped. The boundary's `has_pending` reads queue state, and `ActorRef::tell` sends to the boundary. Using these three mechanisms, the test avoids explicit termination calls or driving the executor outside the block.

## Verification Results

| Check | Result |
|:---|:---|
| Initial run of the target test with no production diff | 1 passed, exit code 0 |
| Separate temporary checkout removing only `self.terminate()` from `ActorSystem::drop` | 1 failed on the post-block queue-drain assertion, exit code 101 |
| Restoring production implementation in the temporary checkout and re-running the same test | 1 passed, exit code 0; temporary checkout discarded |
| Existing `verify_red.py` | `unexpected_pass`, `original_cases: null`, `passed: 1`, `excluded: 0` |

Upstream has 1 `"Scala's Using automatically terminates ActorSystem" in` case. Because the automatic counter also counts the outer `must` as a named block, it cannot determine the actual case count. Independent review cross-checked the scope-exit observation method and negative control against upstream, and added checking actor instance drop in addition to boundary state changes. The ledger counts are based on upstream and actual measurement.

## Ledger Update on Recovery

Because the preparation TAKT run was stopped, the supervisor approved, for #99 only, having the recovery owner update the ledger based on verification and independent review results. Following independent review feedback, actor instance drop was added to the assertions, and both the target test and negative control were re-run. With the production implementation, 1 case passed; disabling termination in `Drop` caused 1 failure on the assertion immediately after the scope.

The `verify_red.py` output was preserved as `unexpected_pass`. Both `actor` and `testkit` were verified with the existing `verify_green.py --crate <crate>` covering tests, Clippy, formatting, syn-check, and aislop. Marking the ledger `green` is grounded in this verification, independent review, and 1 passing Rust test matching the 1 upstream case.

Run the target test with `cargo test -p fraktor-actor --test actor_system_scala213_plus_spec`. Final verification includes `actor` and `testkit` regressions, `check_needs.py` and `rollup.py` for `G0issue99`, `rollup.py` for G0a–G0f, and `Fraktor CI Gate` and `Check unresolved comments` on the final PR HEAD.

## Reconciliation with Pekko v2.0.0 (Added 2026-11-25)

- Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) does not contain `actor-tests/src/test/scala-2.13+/org/apache/pekko/actor/ActorSystemScala213PlusSpec.scala`. Upstream #2486 added this `scala-2.13+` file in 1.x via `3be76d1be7` and placed the same case in `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala` lines L345–351 in 2.0 via `d5ee8a63e3`. The common ancestor `0ca804c7af` did not have this file, so this is not a deletion; the test body is identical in both.
- In the ledger, this goal's node was moved to top-level `retired`, and its case was carried over into `cases.carried` on the `ActorSystemSpec` node. `ActorSystemSpec` remains `unported` (20/1/1) because the other 19 cases are unported, so the suite as a whole is not marked `green`. Retired nodes are excluded from totals, preventing double-counting.
- The Rust test `crates/fraktor-actor/tests/actor_system_scala213_plus_spec.rs` was kept as-is (1 passed), with its header provenance updated to note the new upstream location.
- This goal is kept as a closed v1.7.1 record. Because all of its nodes are retired, `rollup.py --goal G0issue99` does not report completion (exits 1 citing retirement). The `id` in the table above remains pointing to the retired node.
