# Issue #1588: Comparison and Divergence List for Actor Error/Warning Log Publishing Against Upstream Pekko v2.0.0

English | [日本語](./issue-1588-actor-log-publish-gaps.ja.md)

## Overview

In `#1515`, `SharedTables::publish_debug` (`crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:3136-3162`) was updated to call `stream.publish` inside `catcher`, matching upstream `ActorCell.publish` and discarding panics from synchronous subscribers (`function_ref`).
This investigation compares all other actor log publish call sites against Apache Pekko v2.0.0 (SHA `9fbd2283b1cf701c90a1223bf621942c191db61f`) `ActorCell.publish`, `SupervisorStrategy.publish`, and `LoggingAdapter` (`BusLogging`), and adds a RED test for each divergence in [actor_log_publish_subscriber_failure_test.rs](../../crates/fraktor-actor/tests/actor_log_publish_subscriber_failure_test.rs).

## 1. Upstream "discard" paths where fraktor diverges (6 RED cases)

In upstream, `ActorCell.publish` (`actor/ActorCell.scala:747-750`) and `SupervisorStrategy.publish` (`actor/FaultHandling.scala:424-427`) wrap publishing in `try ... catch { case NonFatal(_) => }` to discard subscriber exceptions. In fraktor, all six paths call `stream.publish` directly outside `catcher`, so a panic from a synchronous subscriber (`function_ref`) unwinds out of the executor and terminates the system fatally (exit 255).

| # | Path | Pekko v2.0.0 reference | Current fraktor code | RED test name |
|---|---|---|---|---|
| 1 | `SupervisorStrategy.logFailure` (`Restart` / `Stop` -> `Error`) | `actor/FaultHandling.scala:417-418, 425-427` | `executor_value.rs:8931` -> `log_supervision_failure:9553` -> `publish_supervision_failure:9558-9571` -> `publish_failure_event:9774-9783` | `supervision_error_log_subscriber_panic_does_not_abort_restart` |
| 2 | `SupervisorStrategy.logFailure` (`Resume` -> `Warning`) | `actor/FaultHandling.scala:419-420, 425-427` | `executor_value.rs:8931` -> `log_supervision_failure:9552` -> `publish_warning:3078-3088` | `supervision_resume_warning_log_subscriber_panic_does_not_abort_resume` |
| 3 | `PreRestartException` on `preRestart` failure (`Error`) | `actor/ActorCell.scala:747-750`, `dungeon/FaultHandling.scala:105-108` | `executor_value.rs:9337-9355` -> `publish_failure_event:9774-9783` | `pre_restart_error_log_subscriber_panic_does_not_abort_restart` |
| 4 | `Error` on `postStop` failure | `actor/ActorCell.scala:747-750`, `dungeon/FaultHandling.scala:254-257` | `executor_value.rs:6395-6397` (`run_post_stop`) -> `publish_child_failure:9535-9544` -> `publish_failure_event:9774-9783` | `post_stop_error_log_subscriber_panic_does_not_abort_termination` |
| 5 | `Error` on `handleChildTerminated` failure | `actor/ActorCell.scala:747-750`, `dungeon/FaultHandling.scala:335-339` | `executor_value.rs:6228-6233`, `6370-6375` -> `publish_child_failure:9535-9544` -> `publish_failure_event:9774-9783` | `handle_child_terminated_error_log_subscriber_panic_does_not_abort_parent_failure_handling` |
| 6 | `PostRestartException` on `postRestart` failure (`Error`) | `actor/FaultHandling.scala:417-418, 425-427` | `executor_value.rs:9559-9562` -> `publish_post_restart_failure:9579-9591` -> `publish_failure_event:9774-9783` | `post_restart_error_log_subscriber_panic_does_not_abort_supervision` |

Notes:
- `dungeon/FaultHandling.scala:236` (`Failed` send failure), `:296` (child restart send failure), `:316, 322` (`dropping Failed` Debug), `dungeon/DeathWatch.scala:195, 213` (`BUG: illegal Watch/Unwatch` Warning), and `actor/ActorCell.scala:721` (`received Supervise from unregistered child` Error) do not currently emit log publish calls in fraktor.
- `publish_debug` (`executor_value.rs:3136-3162`) is already wrapped in `catcher` from `#1515`.

## 2. Upstream "do not discard" paths (must not be wrapped during fixes)

| Path | Pekko v2.0.0 reference | Current fraktor code | Caution when fixing |
|---|---|---|---|
| `changing Recreate/Resume into Create` (`Error`) | `dungeon/FaultHandling.scala:94, 138, 142` (direct `system.eventStream.publish` call) | `executor_value.rs:9246, 9293` -> `publish_create_conversion:9757-9770` -> `publish_failure_event` | Wrapping all of `publish_failure_event` in `catcher` would discard this path too, violating upstream behavior. Keep `publish_create_conversion` on the direct-call path. |
| `LoggingAdapter` / `BusLogging`, `LoggingReceive` | `event/Logging.scala:1774+, 2041-2052` (direct `bus.publish` call) | `log_marker_adapter.rs:49, 93`, `logging_receive.rs:129-134`, `actor_context.rs:556, 566` (`fsm.rs:583`, `fsm_transition.rs:102, 113`) | Wrapping all of `publish_warning` or `publish_error` in `catcher` would also discard panics in `ActorContext::publish_warning/error` (`LoggingAdapter` equivalent). Keep the discarding path for `SupervisorStrategy` separate. |
