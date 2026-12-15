# Issue #1588: アクターの Error・Warning 等のログ publish と原典 Pekko v2.0.0 の照合・差一覧

[English](./issue-1588-actor-log-publish-gaps.md) | 日本語

## 概要

`#1515` で `SharedTables::publish_debug`（`crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs:3136-3162`）は原典の `ActorCell.publish` どおり `catcher` 内で `stream.publish` を呼び、同期購読者（`function_ref`）の panic を捨てる形になった。
本調査では `publish_debug` 以外のアクターのログ publish 呼び元を Pekko v2.0.0（SHA `9fbd2283b1cf701c90a1223bf621942c191db61f`）の `ActorCell.publish`・`SupervisorStrategy.publish`・`LoggingAdapter`（`BusLogging`）と照合し、差ごとに RED 試験を [actor_log_publish_subscriber_failure_test.rs](../../crates/fraktor-actor/tests/actor_log_publish_subscriber_failure_test.rs) に追加した。

## 1. 原典「捨てる」経路で fraktor に差がある箇所（RED 対象 6 件）

原典では `ActorCell.publish`（`actor/ActorCell.scala:747-750`）または `SupervisorStrategy.publish`（`actor/FaultHandling.scala:424-427`）が `try ... catch { case NonFatal(_) => }` で購読者の例外を捨てる。fraktor ではいずれも `stream.publish` を `catcher` の外で直呼びしているため、同期購読者（`function_ref`）の panic が executor の外へ巻き戻り、系が fatal（exit 255）で停止する。

| # | 経路 | Pekko v2.0.0 根拠 | fraktor 現状 | RED 試験名 |
|---|---|---|---|---|
| 1 | `SupervisorStrategy.logFailure`（`Restart` / `Stop` → `Error`） | `actor/FaultHandling.scala:417-418, 425-427` | `executor_value.rs:8931` → `log_supervision_failure:9553` → `publish_supervision_failure:9558-9571` → `publish_failure_event:9774-9783` | `supervision_error_log_subscriber_panic_does_not_abort_restart` |
| 2 | `SupervisorStrategy.logFailure`（`Resume` → `Warning`） | `actor/FaultHandling.scala:419-420, 425-427` | `executor_value.rs:8931` → `log_supervision_failure:9552` → `publish_warning:3078-3088` | `supervision_resume_warning_log_subscriber_panic_does_not_abort_resume` |
| 3 | `preRestart` 失敗時の `PreRestartException`（`Error`） | `actor/ActorCell.scala:747-750`, `dungeon/FaultHandling.scala:105-108` | `executor_value.rs:9337-9355` → `publish_failure_event:9774-9783` | `pre_restart_error_log_subscriber_panic_does_not_abort_restart` |
| 4 | `postStop` 失敗時の `Error` | `actor/ActorCell.scala:747-750`, `dungeon/FaultHandling.scala:254-257` | `executor_value.rs:6395-6397` (`run_post_stop`) → `publish_child_failure:9535-9544` → `publish_failure_event:9774-9783` | `post_stop_error_log_subscriber_panic_does_not_abort_termination` |
| 5 | `handleChildTerminated` 失敗時の `Error` | `actor/ActorCell.scala:747-750`, `dungeon/FaultHandling.scala:335-339` | `executor_value.rs:6228-6233`, `6370-6375` → `publish_child_failure:9535-9544` → `publish_failure_event:9774-9783` | `handle_child_terminated_error_log_subscriber_panic_does_not_abort_parent_failure_handling` |
| 6 | `postRestart` 失敗時の `PostRestartException`（`Error`） | `actor/FaultHandling.scala:417-418, 425-427` | `executor_value.rs:9559-9562` → `publish_post_restart_failure:9579-9591` → `publish_failure_event:9774-9783` | `post_restart_error_log_subscriber_panic_does_not_abort_supervision` |

補足:
- `dungeon/FaultHandling.scala:236`（`Failed` 送信失敗）、`:296`（子 restart 送信失敗）、`:316・322`（`dropping Failed` Debug）、`dungeon/DeathWatch.scala:195・213`（`BUG: illegal Watch/Unwatch` Warning）、`actor/ActorCell.scala:721`（`received Supervise from unregistered child` Error）は、現状の fraktor に該当ログの publish 自体が存在しない。
- `publish_debug`（`executor_value.rs:3136-3162`）は `#1515` で既に `catcher` 済み。

## 2. 原典「捨てない」経路（修正時に誤って捨ててはいけない箇所）

| 経路 | Pekko v2.0.0 根拠 | fraktor 現状 | 修正時の注意 |
|---|---|---|---|
| `changing Recreate/Resume into Create`（`Error`） | `dungeon/FaultHandling.scala:94, 138, 142`（`system.eventStream.publish` 直呼び） | `executor_value.rs:9246, 9293` → `publish_create_conversion:9757-9770` → `publish_failure_event` | `publish_failure_event` を丸ごと `catcher` で包むとここも捨ててしまい原典違反になる。`publish_create_conversion` は直呼びの経路に残すこと |
| `LoggingAdapter` / `BusLogging`・`LoggingReceive` | `event/Logging.scala:1774+, 2041-2052`（`bus.publish` 直呼び） | `log_marker_adapter.rs:49, 93`, `logging_receive.rs:129-134`, `actor_context.rs:556, 566`（`fsm.rs:583`, `fsm_transition.rs:102, 113`） | `publish_warning` / `publish_error` を丸ごと `catcher` で包むと `ActorContext::publish_warning/error`（`LoggingAdapter` 相当）も捨ててしまうため、`SupervisorStrategy` 用の捨てる経路と分離すること |
