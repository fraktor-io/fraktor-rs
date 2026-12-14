# Goal G0issue108: MarkerLoggingSpec

English | [日本語](issue-108-marker-logging.ja.md)

[Issue #108](https://github.com/fraktor-io/fraktor-rs/issues/108) targets marker-based logging from Pekko v1.7.1. Upstream has 2 cases for `MarkerLoggerAdapter`: verifying that marker-tagged `info` delivers both message text and the `SECURITY` marker to subscribers, and that marker-tagged `error` delivers the cause exception's `getMessage` separately from the message text. [Pekko v1.7.1 upstream](https://github.com/apache/pekko/blob/9a54d1294c3ac7821bbed3c940769c3d5027d1ff/actor-tests/src/test/scala/org/apache/pekko/event/MarkerLoggingSpec.scala)

## Target Nodes

| id | Rust integration test | Upstream case count |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/event/MarkerLoggingSpec.scala` | `crates/fraktor-actor/tests/marker_logging_spec.rs` | 2 |

The upstream case names are `add markers to logging` and `allow cause exceptions in error messages`. Exclusions: 0. In the ledger, `extends-pekko-spec`, `pekko-spec`, `implicit-sender`, and `expect-msg` are satisfied by G0b, and `event-filter` by G0d.

## write_scope

- The target integration test and the marker-enabled publishing entry point, `LogMarker`, and marker/cause-message storage on `Info`/`Error` needed to make it pass.
- The target node's ledger fields and this goal document.

## Case-by-Case Cross-Check Against Upstream

The full text of `MarkerLoggingSpec.scala` at Pekko v1.7.1 commit `9a54d1294c3ac7821bbed3c940769c3d5027d1ff` was cross-checked against the integrated Rust code.

| Upstream case | Rust case | Subscription and receipt | Directly observed contract |
|:---|:---|:---|:---|
| `add markers to logging` | `add_markers_to_logging` | Subscribes a `TestProbe` to the same `ActorSystem`'s `event_stream` with `EventClass::of::<Info>` and receives via `probe.expect_msg_type::<Info>` | Delivered `Info` has `message() == "This is a security problem"` and `marker()` set to `SECURITY` |
| `allow cause exceptions in error messages` | `allow_cause_exceptions_in_error_messages` | Subscribes a `TestProbe` to the same `ActorSystem`'s `event_stream` with `EventClass::of::<Error>` and receives via `probe.expect_msg_type::<Error>` | Delivered `Error` has `message() == "this is a security crash"`, `cause_message() == Some("Security Exception")`, and `EventFilter::typed(MyException).with_message("this is a security crash").apply(&error)` is true |

`add_markers_to_logging` preserves both the message comparison and the `SECURITY` marker-name comparison. `allow_cause_exceptions_in_error_messages` preserves the message comparison and upstream's `EventFilter[MyException]("this is a security crash")` mute by applying the existing `EventFilter` to the received `Error`, and additionally checks that the `LogMarker::Security` attached to the error is preserved in `marker()`. Upstream's `cause.getMessage` is read via `cause_message()`.

Public entry points for `LogMarker` and `LogMarkerAdapter` are grouped under existing `Logging` (`Logging::LogMarker` / `Logging::LogMarkerAdapter`). The new entry point accepts a dedicated `Logging::LogClass` type; conversion to the integer passed to existing `Info`/`Error` is crate-private (`LogClass::value`), leaving the existing `i32` event contract unchanged. `LogClass::new` stores any `i32` without narrowing the range. Only `LogClass`, `LogClass::new`, `LogMarker`, and `LogMarkerAdapter` are exported. The cause message is generated directly by the adapter from the cause's `Display`, with no public API accepting an arbitrary separate `String`. Construction helper `Error::with_cause_and_message` is crate-private, and the existing `Debug`-only bound on `Error::with_cause` is preserved.

## Intentional Differences from Upstream

| Item | Upstream | Rust handling |
|:---|:---|:---|
| Muting `info` | Calls `system.eventStream.publish(TestEvent.Mute(EventFilter.info()))` | Omitted because `EventFilter` has no `Info` variant; message and marker are observed directly from the `Info` received by subscription. Not an exclusion. |
| Cause representation | Holds a `Throwable` object and reads `cause.getMessage` | Stores the cause name from `Debug` (`MyException`) and the cause message from `Display` (`Security Exception`) in separate fields |
| Logger/filter structure | Passes `DefaultLoggingFilter` | Publishes directly to the existing `EventStream`; public `EventFilter` enum and existing loggers are unchanged |

## Initial Red Evidence

| Command | Exit code | Evidence | Diagnostics |
|:---|---:|:---|:---|
| `cargo test -p fraktor-actor --test marker_logging_spec -- --nocapture` | 101 | `.fraktor-state/issue-108-evidence/stage1-testprobe-target.log`, `stage1-testprobe-summary.md` (canonical checkout) | 4 missing production API diagnostics only: `LogMarkerAdapter` (E0432), `property::LogMarker` (E0432), `Info::marker()` (E0599), `Error::cause_message()` (E0599) |

0 tests executed: this is an intentional compile failure due to missing production APIs, not 2 runtime failures. The initial SHA-256 of the [Rust test](../../crates/fraktor-actor/tests/marker_logging_spec.rs) recorded in stage 1 was `dea9af5c63591fbdb377400be701ad32c6b0291a3d83f85b4c438b8b0be0cc23`. Changes from the initial file were adjusting imports for grouping public entry points under `Logging`, adjusting the `Info` marker comparison to observe `Option`, and adding the `Error` marker retention check to the second upstream case.

## Final Execution Results and Reproduction Commands

Re-measured in the working tree (HEAD `14626a9cf2f7459b285f2e457ca9e227e59c7efc`, stage 1 integrated) after restricting `with_marker` on `Info`/`Error` to crate-private visibility. Logs were saved under `.fraktor-state/issue-108-evidence/stage2-fix-*` with exit codes in corresponding `.exit` files.

| Command | Exit code | Measured result |
|:---|---:|:---|
| `cargo test -p fraktor-actor --test marker_logging_spec` | 0 | 2 passed, 0 failed |
| `cargo test -p fraktor-actor` | 0 | 270 passed, 0 failed |
| `cargo test -p fraktor-testkit` | 0 | 61 passed, 0 failed |
| `cargo test -p fraktor-actor --test log_marker_contract_test` | 0 | 1 passed, 0 failed |
| `cargo fmt --check` | 0 | No diff |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 | No warnings |
| syn-check (`crates/fraktor-actor`, Release/locked) | 0 | 0 violations, 0 parse failures |
| syn-check (`crates/fraktor-testkit`, Release/locked) | 0 | 0 violations, 0 parse failures |

| Ledger command | Exit code | Measured result |
|:---|---:|:---|
| `uv run --with pyyaml python3 ledger/tools/check_needs.py --ledger ledger/nodes.yaml --capabilities ledger/capabilities.yaml --goal G0issue108` | 0 | 1 target node, `needs` closure OK |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0issue108` | 0 | 1 node, 1 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0a` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0b` | 0 | 4 nodes, 4 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0c` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0d` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0e` | 0 | 2 nodes, 2 green, complete |
| `uv run --with pyyaml python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal G0f` | 0 | 2 nodes, 2 green, complete |

`needs` and each `rollup` were executed with `UV_CACHE_DIR=.fraktor-state/issue108-uv-cache` in case temporary file creation in the default `uv` cache was denied. Neither the ledger nor verification logic was modified.

The 2 target cases are included in the actor regression count and are not double-counted. The target ledger node was updated with `status: green`, `cases.total/ported/passing: 2`, `excluded: []`, `rust.crate: fraktor-actor`, `rust.test_file: crates/fraktor-actor/tests/marker_logging_spec.rs`, and `goal: G0issue108`. Other nodes and capability definitions were not modified.

## Auxiliary Compatibility Test

`crates/fraktor-actor/tests/log_marker_contract_test.rs` is 1 auxiliary test, separate from the 2 upstream cases, verifying one point not covered by existing regressions. It is not added to the ledger's ported count.

| Contract | Observed invariant |
|:---|:---|
| Unmarked events | `Info::new` / `Error::new` carry no marker (the 2 upstream cases observe only marked events and would not catch a buggy implementation that attaches a default marker) |

The `Debug`-only bound of `Error::with_cause` and preservation of message, source, class, and MDC in existing constructors are already verified by existing regressions (such as `test_event_listener_spec` in `cargo test -p fraktor-testkit`), so no duplicate cases were added.

## Evidence Sources and Verification Limits

Initial red references the saved evidence from the canonical checkout (`.fraktor-state/issue-108-evidence/stage1-testprobe-target.log`, `stage1-testprobe-summary.md`) and was not re-run in this working tree. Final measurements were executed in the working tree and correspond to `stage2-fix-target.log`, `stage2-fix-actor.log`, `stage2-fix-testkit.log`, `stage2-fix-contract.log`, `stage2-fix-fmt.log`, `stage2-fix-clippy.log`, `stage2-fix-syn-check-actor.log`, `stage2-fix-syn-check-testkit.log`, `stage2-fix-check-needs.log`, `stage2-fix-rollup-<goal>.log`, and their `.exit` files. Executed commands and exit codes are listed in `stage2-fix-commands.json`. Logs are untracked via `legacy-workflow/.gitignore`.

## Reconciliation with Pekko v2.0.0 (Added 2026-11-25)

Reconciled after switching the baseline to Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`). Because v1.7.1 is not an ancestor of v2.0.0, both branches were compared from their common ancestor `0ca804c7af`. The body above records the v1.7.1 reconciliation and is kept intact; only the v2.0.0 status and verdict are added here. `verified_against` in the ledger was updated to v2.0.0 (batch 3, `docs/baseline/pekko-v2.0.0-migration/batch-3.md`; nodes handled in batches 1 and 2 are in their respective records).

- Tests grew by 2 cases (2 → 4) in `c0e9406bfd` #3263. Porting and red/green records are in `docs/baseline/pekko-v2.0.0-migration/batch-1.md`.
- Omitting `info` Mute (`TestEvent.Mute(EventFilter.info())`) applies for the same reason to the 2 added cases: Mute only suppresses output without affecting delivery to subscribers, so omitting it does not change observations. Not an exclusion.
- Cause representation (separating `Debug` and `Display`) and logger/filter structure: unchanged. Changes in `Logging.scala` are only replacing `ReentrantGuard` with `ReentrantLock` (`7fb098985b`) and syntax updates.
