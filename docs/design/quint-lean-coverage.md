# Quint → Lean 不変条件・遷移対応表

> **現在の仕組み（`main`、2026-12-19）。** `main` のマージキューは無効である（#1244）。PR は必須チェックが緑になり、会話がすべて解決すると auto-merge（`gh pr merge --auto --squash`）で入る。この文書が書く `merge_group` の run はもう起きない。各ジョブがイベントごとにどのランナーで流れるかは、`xtask workflow-route render` がルーティング表から生成する（#1319）。重い検査は `main` で 1 時間に 1 回流れる（`ci.yml` と `lean-verify.yml` の schedule）。ただし platform のジョブ（Windows、`id-allocator`、link check の macOS の行）は 03:17 UTC の run でだけ流れる。GitHub がその schedule をまばらにしか届けない間は、`main` への 1 時間ごとの `workflow_dispatch` の run が代わりを務める（#1349）。Lean Verify は対象ごとに 1 ファイルの `tools/lean/targets/<Name>.json` を読む。
>
> **issue の番号。** `legacy-N` の形の参照は、このリポジトリを 2026-12-14 に作り直す前の tracker の issue や PR の番号である。ここでは解決しないので、ラベルとしてだけ残す。

振る舞いのマスターである Quint（`crates/*/specs/*.qnt`、うち `quint-verify/*.json` 登録済み）の不変条件・遷移と、`tools/lean/` 配下の Lean 4 定理との対応を記録する正本である。

## 運用とマージキュー安全設計

- 既定検査 `uv run python3 scripts/quint_lean_inventory.py --check docs/design/quint-lean-coverage.md --max-p 4` は `scripts/check_fast_gates.sh`（CI `Fast gates`）で実行する。
- 既定 `--check` は**本表に記載された全エントリ**に対して以下を機械検査する。
  1. 形式整合（必須セクション・列数・種別 `val`/`action`/`def`・状態 `L`/`P`/`M`/`?`）と重複禁止（同一 `.qnt` + 種別 + 項目名の二重登録、同一 Lean 定理の二重登録を拒否）。
  2. 実在整合（`.qnt` ファイルと宣言、`L` 行の `.lean` ファイル・定理名・`sorry`/`admit` ゼロ、`P` 行および Quint 外 Lean モジュールの Rust/ツールパス実在）。
  3. 追跡・根拠整合（`P`/`?` 行の GitHub issue 参照、`M` 行の非空理由、`--max-p` による `P` 基準値上限チェック）。
- **マージキュー安全根拠（PR legacy-1710 の学び）**：既定 `--check` は、並行 PR が新しく追加した未登録の `.qnt`・`quint-verify/*.json`・`tools/lean/**/*.lean` をエラーにしない（未登録件数は情報出力のみ）。これにより、個別の Quint/Lean PR が本表を同時に触らなくてもマージキュー合流時の偽失敗を起こさない。網羅集計や未登録棚卸しは定期監査時に `--report` または `--strict-unregistered` で確認する。

### 状態凡例

| 状態 | 意味 | 必須項目 |
|---|---|---|
| `L` | Lean 4 で証明済み（`sorry`/`admit` なし） | `tools/lean/...lean::theorem` |
| `P` | Lean 4 証明予定（純粋判定・値オブジェクト・状態遷移規則） | 対象 Rust パス＋追跡 issue（`#N` または URL） |
| `M` | Lean 対象外（並行・ロック・I/O・スケジューラ駆動など。Quint/MBT で検証） | 対象外とする理由（非空） |
| `?` | 境界仕分け待ち | 追跡 issue（`#N` または URL） |

## Quint → Lean 対応表

| .qnt | 種別 | 項目名 | 状態 | Lean 定理 / Rust 対象 | 追跡 / 根拠 |
|---|---|---|---|---|---|
| `crates/fraktor-actor/specs/single_consumer_mailbox.qnt` | `action` | `selectKind` | L | `tools/lean/DispatcherResolution/Proofs.lean::fifo_capacity_refines`, `tools/lean/DispatcherResolution/Proofs.lean::fifo_unbounded_refines`, `tools/lean/DispatcherResolution/Proofs.lean::fifo_sharing_refines` | Extracted FIFO capacity and consumer requirements |
| `crates/fraktor-actor/specs/single_consumer_mailbox.qnt` | `val` | `invariant` | L | `tools/lean/DispatcherResolution/Proofs.lean::single_consumer_unbounded_markers`, `tools/lean/DispatcherResolution/Proofs.lean::non_blocking_bounded_markers` | Queue markers only. MBT checks delivery, overflow and termination. |
| `crates/fraktor-actor/specs/restart_permission.qnt` | `action` | `requestWith` | L | `tools/lean/RestartHistory/Proofs.lean::request_permission_refines`, `tools/lean/RestartHistory/Proofs.lean::retries_in_window_okay_refines` | Aeneas 抽出＋洗練証明 |
| `crates/fraktor-actor/specs/restart_permission.qnt` | `val` | `belowOneDenies` | L | `tools/lean/RestartHistory/Proofs.lean::below_one_denies` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/restart_permission.qnt` | `val` | `noLimitNoWindowPermits` | L | `tools/lean/RestartHistory/Proofs.lean::no_limit_no_window_permits` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/restart_permission.qnt` | `val` | `plainCountsEveryRequest` | L | `tools/lean/RestartHistory/Proofs.lean::plain_counts_every_request` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/restart_permission.qnt` | `val` | `insideWindowCounts` | L | `tools/lean/RestartHistory/Proofs.lean::inside_window_counts` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/restart_permission.qnt` | `val` | `expiredWindowReopens` | L | `tools/lean/RestartHistory/Proofs.lean::expired_window_reopens` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/token_bucket.qnt` | `action` | `offerWith` | L | `tools/lean/TokenBucket/Proofs.lean::offer_step`, `tools/lean/TokenBucket/Proofs.lean::tail_exact` | Aeneas 抽出＋遷移証明 |
| `crates/fraktor-actor/specs/token_bucket.qnt` | `val` | `invariant` | L | `tools/lean/TokenBucket/Proofs.lean::offer_qnt_invariants`, `tools/lean/TokenBucket/Proofs.lean::offer_keeps_state` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/receive_timeout.qnt` | `action` | `init` | L | `tools/lean/ReceiveTimeout/Proofs.lean::new_refines` | Aeneas 抽出＋初期化証明 |
| `crates/fraktor-actor/specs/receive_timeout.qnt` | `action` | `setTimeout` | L | `tools/lean/ReceiveTimeout/Proofs.lean::set_receive_timeout_refines` | Aeneas 抽出＋遷移証明 |
| `crates/fraktor-actor/specs/receive_timeout.qnt` | `action` | `stop` | L | `tools/lean/ReceiveTimeout/Proofs.lean::cancel_task_refines` | Aeneas 抽出＋遷移証明 |
| `crates/fraktor-actor/specs/receive_timeout.qnt` | `val` | `scheduledOnlyWhenFinite` | L | `tools/lean/ReceiveTimeout/Proofs.lean::scheduled_refines` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/resizable_pool.qnt` | `val` | `startsAtLowerBound` | L | `tools/lean/ResizerBounds/Proofs.lean::starts_at_lower_bound` | Aeneas 抽出＋境界証明 |
| `crates/fraktor-actor/specs/resizable_pool.qnt` | `val` | `withinUpperBound` | L | `tools/lean/ResizerBounds/Proofs.lean::clamp_size_within_bounds` | Aeneas 抽出＋境界証明 |
| `crates/fraktor-actor/specs/event_stream_subscriptions.qnt` | `action` | `startLoggers` | L | `tools/lean/LoggerInit/Proofs.lean::decide_refines`, `tools/lean/LoggerInit/Proofs.lean::decide_satisfies_spec` | Aeneas 抽出＋判定証明 |
| `crates/fraktor-actor/specs/event_stream_subscriptions.qnt` | `val` | `onlyAnsweringLoggersStart` | L | `tools/lean/LoggerInit/Proofs.lean::only_answering_loggers_start`, `tools/lean/LoggerInit/Proofs.lean::only_timed_out_warns`, `tools/lean/LoggerInit/Proofs.lean::start_and_warn_mutually_exclusive` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/bounded_push_wait.qnt` | `def` | `fromDuration` | L | `tools/lean/BoundedPushWait/PushTimeoutProofs.lean::zero_duration_is_immediate`, `tools/lean/BoundedPushWait/PushTimeoutProofs.lean::positive_duration_is_finite` | Quint は (秒, ナノ秒) が (0, 0)、(1, 0)、(0, 1)、(2, 3) の 4 入力を検査。Lean は秒が `u64` の範囲で、ナノ秒が 0 以上 10 億未満の全入力を証明 |
| `crates/fraktor-actor/specs/bounded_push_wait.qnt` | `def` | `isImmediate` | L | `tools/lean/BoundedPushWait/PushTimeoutProofs.lean::is_immediate_on_immediate`, `tools/lean/BoundedPushWait/PushTimeoutProofs.lean::is_immediate_on_finite`, `tools/lean/BoundedPushWait/PushTimeoutProofs.lean::is_immediate_on_infinite` | Aeneas 抽出＋3 変種の即時判定 |
| `crates/fraktor-actor/specs/bounded_push_wait.qnt` | `val` | `zeroPushTimeout` | L | `tools/lean/BoundedPushWait/PushTimeoutProofs.lean::zero_is_immediate` | Aeneas で抽出した `ZERO` の値 |
| `crates/fraktor-actor/specs/bounded_push_wait.qnt` | `val` | `infinitePushTimeout` | L | `tools/lean/BoundedPushWait/PushTimeoutProofs.lean::infinite_is_infinite` | Aeneas で抽出した `INFINITE` の値 |
| `crates/fraktor-actor-typed/specs/actor_timers_real_system.qnt` | `action` | `receive` | L | `tools/lean/TimerIntercept/Proofs.lean::decide_matches_spec`, `tools/lean/TimerIntercept/Proofs.lean::decide_delivers_and_removes_once` | Aeneas 抽出＋世代照合証明 |
| `crates/fraktor-actor-typed/specs/actor_timers_real_system.qnt` | `val` | `noStaleDelivery` | L | `tools/lean/TimerIntercept/Proofs.lean::decide_never_delivers_stale` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/death_pact_supervision.qnt` | `val` | `invI3DefaultStopsDeathPact` | P | `crates/fraktor-actor-kernel/src/kernel/actor/supervision` | #56 |
| `crates/fraktor-actor/specs/death_pact_supervision.qnt` | `action` | `supervisorDecide` | P | `crates/fraktor-actor-kernel/src/kernel/actor/supervision` | #56 |
| `crates/fraktor-actor/specs/ask_pipe_timeout.qnt` | `val` | `invariant` | L | `tools/lean/AskPipeTimeout/Proofs.lean::init_preserves_invariant`, `tools/lean/AskPipeTimeout/Proofs.lean::rust_pipe_first_preserves_invariant`, `tools/lean/AskPipeTimeout/Proofs.lean::rust_pipe_second_preserves_invariant`, `tools/lean/AskPipeTimeout/Proofs.lean::rust_reply_preserves_invariant`, `tools/lean/AskPipeTimeout/Proofs.lean::rust_fail_reply_preserves_invariant`, `tools/lean/AskPipeTimeout/Proofs.lean::rust_expire_preserves_invariant`, `tools/lean/AskPipeTimeout/Proofs.lean::rust_terminate_preserves_invariant` | 初期状態と全遷移での不変条件保存 |
| `crates/fraktor-actor/specs/ask_pipe_timeout.qnt` | `action` | `expire` | L | `tools/lean/AskPipeTimeout/Proofs.lean::expire_refines` | 期限切れの遷移の精緻化 |
| `crates/fraktor-actor/specs/fsm_termination.qnt` | `val` | `oncePerReason` | P | `crates/fraktor-actor-kernel/src/kernel/actor/fsm/fsm_value.rs` | #1398 |
| `crates/fraktor-actor/specs/fsm_transition.qnt` | `val` | `nextStateDataClearedAfterTransition` | P | `crates/fraktor-actor-kernel/src/kernel/actor/fsm/make_transition.rs` | #1398 |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `val` | `closedWatchAnswered` | L | `tools/lean/MailboxRouting/Proofs.lean::closed_watch_answered` | Aeneas extraction and proof of `ClosedSystemMessageRoute::decide` (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `val` | `lettersMatchSent` | L | `tools/lean/MailboxRouting/Proofs.lean::letters_match_sent` | Aeneas extraction and proof of `ClosedSystemMessageRoute::decide` (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `val` | `invariant` | L | `tools/lean/MailboxRouting/Proofs.lean::closed_routing_invariant` | Aeneas extraction and proof of full closed-mailbox system-message routing table (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `def` | `expectedLetter` | L | `tools/lean/MailboxRouting/Proofs.lean::expected_letter_refines` | Aeneas extraction and proof of `ClosedSystemMessageRoute::is_suppressed_system_dead_letter` (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `action` | `watchClosed` | L | `tools/lean/MailboxRouting/Proofs.lean::watch_closed_refines` | Aeneas extraction and proof of closed-mailbox `Watch` routing (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `action` | `unwatchClosed` | L | `tools/lean/MailboxRouting/Proofs.lean::unwatch_closed_refines` | Aeneas extraction and proof of closed-mailbox `Unwatch` silent ignore (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `action` | `stopClosed` | L | `tools/lean/MailboxRouting/Proofs.lean::stop_closed_refines` | Aeneas extraction and proof of closed-mailbox `Terminate` suppressed dead letter (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `action` | `resumeClosed` | L | `tools/lean/MailboxRouting/Proofs.lean::resume_closed_refines` | Aeneas extraction and proof of closed-mailbox `Resume` plain dead letter (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `action` | `recreateClosed` | L | `tools/lean/MailboxRouting/Proofs.lean::recreate_closed_refines` | Aeneas extraction and proof of closed-mailbox `Recreate` plain dead letter (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/closed_system_message_route.rs`, #57) |
| `crates/fraktor-actor/specs/closed_mailbox_routing.qnt` | `action` | `stopChild` | M | - | Concurrent child stop / mailbox close & drain ordering (`Mailbox::close`, `ActorCell` termination). Verified by Quint Verify and MBT; pure status-word close/scheduling guards are proved in `tools/lean/MailboxRouting/Proofs.lean::status_*` (#57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `val` | `rejectedOnSender` | L | `tools/lean/MailboxRouting/Proofs.lean::rejected_on_sender` | Aeneas extraction and proof of inline sender-thread rejection (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `val` | `suppressedRoutedAsSuppressedDeadLetter` | L | `tools/lean/MailboxRouting/Proofs.lean::suppressed_routed_as_suppressed_dead_letter` | Aeneas extraction and proof of `DeadLetterSuppression` routing (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `val` | `eachTellAccountedFor` | L | `tools/lean/MailboxRouting/Proofs.lean::each_tell_accounted_for` | Aeneas extraction and proof that every user tell is either accepted or inline-published (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `val` | `invariant` | L | `tools/lean/MailboxRouting/Proofs.lean::mailbox_dead_letter_invariant` | Aeneas extraction and proof of `RejectedEnvelopeRoute::decide_enqueue` invariant (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `action` | `tellAccepted` | L | `tools/lean/MailboxRouting/Proofs.lean::tell_accepted_refines` | Aeneas extraction and proof of open-mailbox enqueue acceptance (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `action` | `tellOverflow` | L | `tools/lean/MailboxRouting/Proofs.lean::tell_overflow_refines` | Aeneas extraction and proof of plain-payload overflow routing (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `action` | `tellOverflowSuppressed` | L | `tools/lean/MailboxRouting/Proofs.lean::tell_overflow_suppressed_refines` | Aeneas extraction and proof of suppressed-payload overflow routing (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `action` | `tellStopped` | L | `tools/lean/MailboxRouting/Proofs.lean::tell_stopped_refines` | Aeneas extraction and proof of plain-payload stopped-mailbox routing (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `action` | `tellStoppedSuppressed` | L | `tools/lean/MailboxRouting/Proofs.lean::tell_stopped_suppressed_refines` | Aeneas extraction and proof of suppressed-payload stopped-mailbox routing (`crates/fraktor-actor-kernel-domain/src/dispatch/mailbox/rejected_envelope_route.rs`, #57) |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `action` | `drain` | M | - | Mailbox drain loop and dispatcher execution (`Mailbox::close`, `ManualExecutor`). Explicit non-goal in #57; verified by Quint Verify and MBT |
| `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt` | `action` | `stop` | M | - | Quiescent mailbox stop and concurrent close ordering. Explicit non-goal in #57; verified by Quint Verify and MBT; pure status-word transitions are proved in `tools/lean/MailboxRouting/Proofs.lean::status_*` |
| `crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt` | `val` | `invariant` | L | `tools/lean/DeadLetterWarningSubscription/Proofs.lean::rust_filter_matches_refines`, `tools/lean/DeadLetterWarningSubscription/Proofs.lean::spec_stream_delegates_routed_dead_letters`, `tools/lean/DeadLetterWarningSubscription/Proofs.lean::spec_stream_accepts_and_counts_own_filters`, `tools/lean/DeadLetterWarningSubscription/Proofs.lean::init_preserves_invariant`, `tools/lean/DeadLetterWarningSubscription/Proofs.lean::rust_publishLogEvent_preserves_invariant`, `tools/lean/DeadLetterWarningSubscription/Proofs.lean::stop_preserves_invariant` | Aeneas extraction of `EventFilterDecision` and `EventFilterSource` plus invariant preservation across all `step` transitions (#1399) |
| `crates/fraktor-testkit/specs/dead_letter_warning_subscription.qnt` | `action` | `publishAfterStop` | M | - | ①テストキット実行時の購読・イベント配信順序（Quint/MBT で検証） |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `action` | `arrive` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::attach_refines` | Aeneas 抽出＋洗練証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `action` | `leave` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::detach_refines`, `tools/lean/DispatcherLifecycle/Proofs.lean::on_idle_refines` | Aeneas 抽出＋洗練証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `action` | `fire` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::shutdown_timer_fired_refines`, `tools/lean/DispatcherLifecycle/Proofs.lean::shut_if_idle_refines` | Aeneas 抽出＋洗練証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `action` | `dropTimer` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::schedule_refused_refines` | Aeneas 抽出＋洗練証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `action` | `use` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::ensure_executor_refines` | Aeneas 抽出＋洗練証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `action` | `terminate` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::terminate_refines` | Aeneas 抽出＋洗練証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `val` | `invariant` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::invariant_init`, `tools/lean/DispatcherLifecycle/Proofs.lean::invariant_step` | Quint の step に対する帰納的不変条件 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `val` | `noShutdownWithInhabitants` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::rust_shutdown_only_when_idle` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `val` | `noCreateWithoutInhabitant` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::rust_creates_only_for_an_inhabitant` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `val` | `noStranded` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::rust_inhabitant_gets_an_executor` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `val` | `idleExecutorIsScheduled` | L | `tools/lean/DispatcherLifecycle/Proofs.lean::rust_last_detach_schedules` | Aeneas 抽出＋不変条件証明 |
| `crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` | `action` | `closeScheduler` | M | - | ①スケジューラの close と run-on-close の実行（`invariant_step` が遷移の不変条件を、MBT `lazy_dispatcher_executor_mbt_test.rs` が実 scheduler を検証） |
| `crates/fraktor-stream-kernel/specs/actor_ref_sink.qnt` | `def` | `matchesAcknowledgement` | M | - | 返信の分類と設定の形（ACK なし・同型・返信型の指定）の照合で、数値の値比較は持たない（値比較は `numeric_ack_values.qnt` の `matchesValue`）。MBT `actor_ref_sink_mbt_test.rs` が公開 Sink で照合する（#78） |
| `crates/fraktor-stream-kernel/specs/numeric_ack_rounding.qnt` | `def` | `acknowledges` | M | - | 固定の Long の ACK と Float の返信の受理判定。MBT `numeric_ack_rounding_mbt_test.rs` が公開 Sink で照合し、二重丸めの変異は負の対照 `numeric_ack_rounding_rejects_rounding_through_double` が落とす。受理判定そのものは Lean の定理ではない。判定が使う直接の丸めの性質は Quint 外の `IntegerRounding.lean::binary32Rounds`（#78） |
| `crates/fraktor-stream-kernel/specs/numeric_ack_values.qnt` | `def` | `matchesValue` | M | - | 値の類（NaN・±0・3つの型で表せる有限値）と9通りの型の組の受理判定。MBT `numeric_ack_values_mbt_test.rs` が公開 Sink で照合し、負の対照2つ（NaN が自身と一致する変異、精度をまたぐ ±0 を区別する変異）を落とす。Quint の類から `NumericAck` への対応は Lean の定理ではない。全ビットの値比較は Quint 外の `Matches.lean::extractedMatches`（`specMatches` は原典の `equalsNumNum` を写した定義で、この def の翻訳ではない）（#78） |
| `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` | `action` | `offerWith` | L | `tools/lean/RemoteDomain/Proofs.lean::seq_no_next_strictly_monotonic`, `tools/lean/RemoteDomain/Proofs.lean::seq_no_next_none_at_max`, `tools/lean/RemoteDomain/Proofs.lean::try_allocate_rejects_full_window` | Aeneas extraction and proof of monotonic `SeqNo` and `system-message-buffer-size` overflow rejection (Part of #441) |
| `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` | `val` | `withinCapacity` | L | `tools/lean/RemoteDomain/Proofs.lean::try_allocate_preserves_within_capacity`, `tools/lean/RemoteDomain/Proofs.lean::apply_reply_preserves_within_capacity` | Aeneas extraction and proof that allocation and cumulative reply preserve `withinCapacity` (Part of #441) |
| `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` | `def` | `prefix` | L | `tools/lean/RemoteDomain/Proofs.lean::apply_reply_releases_only_prefix` | Aeneas extraction and proof of cumulative `Ack(n)` prefix release and stale/future rejection (Part of #441) |
| `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` | `val` | `receiptIsInOrder` | L | `tools/lean/RemoteDomain/Proofs.lean::receipt_decision_in_order_and_duplicate_suppression`, `tools/lean/RemoteDomain/Proofs.lean::receipt_decision_suppresses_duplicates` | Aeneas extraction and proof of in-order delivery, duplicate suppression, and gap `Nack` (Part of #441) |
| `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` | `def` | `clearQueues` | L | `tools/lean/RemoteDomain/Proofs.lean::clear_resets_window_and_counts_discarded` | Aeneas extraction and proof of window clear and discarded count (Part of #441) |
| `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` | `def` | `admittedFromPeer` | L | `tools/lean/RemoteDomain/Proofs.lean::clear_incarnation_and_uid_guards` | Aeneas extraction and proof of peer UID admission and incarnation clear guard (Part of #441) |
| `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` | `action` | `upstreamFinished` | L | `tools/lean/RemoteDomain/Proofs.lean::delivery_phase_draining_and_stopped` | Aeneas extraction and proof of `DeliveryPhase` draining and terminal stop transitions (Part of #441) |
| `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` | `def` | `added` | L | `tools/lean/EventSubclassLinks/Proofs.lean::mem_added` | Characterizes the routes a declaration adds. (#431) |
| `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` | `action` | `declare` | L | `tools/lean/EventSubclassLinks/Proofs.lean::mem_declare`, `tools/lean/EventSubclassLinks/Proofs.lean::declare_invariant`, `tools/lean/EventSubclassLinks/Proofs.lean::declare_refines` | Proves that the Aeneas extraction refines the model and that declarations preserve its invariants. (#431) |
| `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` | `val` | `noSelfRoute` | L | `tools/lean/EventSubclassLinks/Proofs.lean::declare_noSelfRoute` | The model proof applies to the Aeneas extraction via `declare_refines`. (#431) |
| `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` | `val` | `directRouted` | L | `tools/lean/EventSubclassLinks/Proofs.lean::declare_directRouted` | The model proof applies to the Aeneas extraction via `declare_refines`. (#431) |
| `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` | `val` | `transitive` | L | `tools/lean/EventSubclassLinks/Proofs.lean::declare_transitive` | The model proof applies to the Aeneas extraction via `declare_refines`. (#431) |
| `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` | `val` | `witnessed` | L | `tools/lean/EventSubclassLinks/Proofs.lean::declare_witnessed` | The model proof applies to the Aeneas extraction via `declare_refines`. (#431) |
| `crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` | `val` | `recipesValid` | L | `tools/lean/EventSubclassLinks/Proofs.lean::added_recipesValid` | The model proof applies to the Aeneas extraction via `declare_refines`. (#431) |
| `tools/xtask/specs/quint_fixture_violations.qnt` | `def` | `verdictOf` | L | `tools/lean/QuintFixtures.lean::violation_baseline_iff`, `tools/lean/QuintFixtures.lean::violation_action_ok_iff`, `tools/lean/QuintFixtures.lean::violation_traces_agree_iff` | Aeneas 抽出＋判定証明 |
| `tools/xtask/specs/quint_fixture_violations.qnt` | `def` | `clean` | L | `tools/lean/QuintFixtures.lean::violation_clean_iff` | Aeneas 抽出＋総合判定証明 |
| `tools/xtask/specs/quint_fixture_violations.qnt` | `val` | `invariant` | M | - | 判定フィールドの組み合わせは Quint Verify（`invariant`、max_steps 3）と MBT `replay_violation_checks` で検証し、抽出した純粋判定は `violation_*_iff` が証明する |
| `tools/xtask/specs/quint_fixture_violations.qnt` | `action` | `observe` | M | - | 観測値から判定を記録する遷移。Quint Verify と MBT `replay_violation_checks` が実 CLI を再生する |
| `tools/xtask/specs/quint_fixture_violations.qnt` | `action` | `init` | M | - | 初期状態。Quint Verify と MBT `replay_violation_checks` が再生する |
| `tools/xtask/specs/quint_fixture_violations.qnt` | `action` | `step` | M | - | 全真偽値組み合わせを探索する遷移。Quint Verify が不変条件を検査し、MBT が固定実行を再生する |

## Quint 外の Lean 証明モジュール

`.qnt` を経由せず Rust 実装（原典 Pekko v2.0.0 やツール判定器）から直接 Aeneas/Lean 4 で証明しているモジュールである。

| Lean ファイル | 定理名 | 対象 Rust パス | 根拠 |
|---|---|---|---|
| `tools/lean/ChildSelection/Proofs.lean` | `pick_eq` | `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/single_child.rs` | Pekko `Children.getSingleChild` の値オブジェクト選択規則 |
| `tools/lean/ChildSelection/Proofs.lean` | `pick_from_eq` | `crates/fraktor-actor-kernel/src/kernel/actor/actor_ref/single_child.rs` | 終了済み親セルからの選択拒否規則 |
| `tools/lean/FraktorBits/Proofs.lean` | `ceiling_spec` | `crates/fraktor-actor-kernel/src/kernel/collections/frequency_sketch/bits.rs` | 2 の冪乗切り上げの純粋ビット演算証明 |
| `tools/lean/StreamNumericAck/Matches.lean` | `extractedMatches` | `crates/fraktor-stream-kernel-domain/src/actor_interop/numeric_ack.rs` | 抽出した `NumericAck::matches` が全ビットで原典の数値の値比較 `specMatches`（`BoxesRunTime.equalsNumNum`）を判定する証明。同じ個体の比較は対象外（#78） |
| `tools/lean/StreamNumericAck/IntegerRounding.lean` | `binary32Rounds` | `crates/fraktor-stream-kernel-domain/src/actor_interop/numeric_ack.rs` | 全 i64 を binary32 へ1回だけ最近接偶数で丸める証明（#78） |
| `tools/lean/RoundUp/Proofs.lean` | `round_up_spec` | `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/round_up.rs` | スケジューラ tick 切り上げの純粋計算証明 |
| `tools/lean/RoundUpModel.lean` | `roundUp_on_grid` | `crates/fraktor-actor-kernel/src/kernel/actor/scheduler/round_up.rs` | `round_up` 参照モデルの格子整列証明 |
| `tools/lean/ledger-domain/LedgerDomain/Goal.lean` | `goal_complete_iff` | `tools/ledger-domain/src/lib.rs` | 台帳ゴール完了判定器の純粋判定証明 |
| `tools/lean/ledger-domain/LedgerDomain/Done.lean` | `green_done_has_no_ignored_tests` | `tools/ledger-domain/src/lib.rs` | 台帳 done 判定の無視テスト除外証明 |
| `tools/lean/syn-check/SynCheck/Properties.lean` | `firstForeign_some` | `tools/syn-check/judge/src/lib.rs` | `lock-callback` 判定器の外部型検出証明 |
| `tools/lean/syn-check/SynCheck/Refine.lean` | `is_closure_trait_spec` | `tools/syn-check/judge/src/lib.rs` | `syn-check` 判定器ループの洗練証明 |
| `tools/lean/StartWait/Proofs.lean` | `timed_out_when_unstarted_and_open_at_deadline` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | An open mailbox with startup still pending times out at the deadline. |
| `tools/lean/StartWait/Proofs.lean` | `never_continues_when_started_or_closed` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | Startup or closure takes precedence over timeout and polling. |
| `tools/lean/StartWait/Proofs.lean` | `closed_before_start_always_fails` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | Closure before startup fails startup. |
| `tools/lean/StartWait/Proofs.lean` | `started_and_open_always_succeeds` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | Startup with an open mailbox succeeds. |
| `tools/lean/StartWait/Proofs.lean` | `drive_only_when_pending_before_deadline` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | Only a pending start before the deadline can drive another step. |
| `tools/lean/StartWait/Proofs.lean` | `missing_poll_result_sleeps` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | The helper treats a missing result as idle. |
| `tools/lean/StartWait/Proofs.lean` | `idle_step_sleeps` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | An idle step requests a pause. |
| `tools/lean/StartWait/Proofs.lean` | `delivered_step_rechecks_without_sleep` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | A delivery triggers an immediate recheck. |
| `tools/lean/StartWait/Proofs.lean` | `bounded_sleep_within_remaining_and_cap` | `crates/fraktor-testkit/src/test_actor_ref/start_wait_step.rs` | The pause is bounded by the remaining time and the polling cap. |
