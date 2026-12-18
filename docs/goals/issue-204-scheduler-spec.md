# ゴール G0issue204：classic SchedulerSpec

## 対象ノード

| id | Rust の統合テスト | 原典のケース数 |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala` | `crates/fraktor-actor/tests/scheduler_spec.rs` | 52 |

台帳は原典52件、移植48件、成功48件、除外4件。ノードは、起動中の警告の出し先のずれ（[#1187](https://github.com/fraktor-io/fraktor-rs/issues/1187)）が閉じるまで red のままにする。一時的なずれのあるノードは移植済みに数えない、という決まりによる。

## 数え方

Pekko v2.0.0 の `SchedulerSpec.scala` にある39個のテスト宣言を、固定遅延と固定レートで登録する13個を各2件として数えると52件になる。内訳は両スイートが共有する29件、`LightArrayRevolverSchedulerSpec` 固有の22件、`LightArrayRevolverSchedulerAdjustConfigSpec` 固有の1件。Scala は共有29件を両方のスイートで登録するため、実行の登録数は81件になる。台帳では共有する原典ケースを1件ずつ数える。 [Pekko v2.0.0 の原典](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala)

着手時の台帳は、対応試験がある47件と承認済みの除外4件を記録していた。設定補正の1件が未移植だった。この移植で設定補正の1件を足し、原典52件のうち移植48件、成功48件、除外4件になる。Rust の主ファイルには、このほかに統合試験と時計差し替えの補助試験が14件ある。 [台帳](../../ledger/nodes.yaml)・[Rust の試験](../../crates/fraktor-actor/tests/scheduler_spec.rs)・[Issue #204](https://github.com/fraktor-io/fraktor-rs/issues/204)

## Scheduler の公開契約

`ActorSystem::scheduler()` から単発、固定遅延、固定レートの予約を行う。試験では `Clock` を差し替え、時刻を進めてから配送とコールバックを観測する。固定遅延と固定レートの両方に展開する箇所には、対応する Rust の試験名をその順に示す。 [Scheduler の公開 API](../../crates/fraktor-actor-kernel/src/kernel/actor/scheduler/scheduler_trait.rs)

| 原典行 | 観測する契約 | `scheduler_spec.rs` の試験 |
| --- | --- | --- |
| 99 | 単発のメッセージとコールバックは初回の期限前に届かず、各1回だけ実行する | `schedule_once_schedules_once` |
| 123 | 予約した10件を取り消すと、期限が過ぎても受信しない | `schedule_once_is_cancellable` |
| 129 | 実行前の取消は初回だけ成功し、取消済みの状態を保つ | `schedule_once_is_canceled_if_cancel_performed_before_execution` |
| 137 | 実行前の取消は `SchedulerTask::cancelled` に1回通知する | `schedule_once_notifies_callback_if_cancel_performed_before_execution` |
| 148 | 実行済みの単発は取り消せない | `schedule_once_not_canceled_if_cancel_performed_after_execution` |
| 158 | 300件を予約し、すべての配送時刻を調べる。Rust は各予約の期限を下限として比較する | `schedule_once_never_fires_prematurely` |
| 192 | 0〜3秒の乱れた遅延で10万件の単発を予約し、10秒以内に全件が期限以降に実行される。乱数は再現できる決まった列にした | `schedule_once_survives_being_stressed_without_cancellation` |
| 222 × 2 | メッセージ版とタスク版の反復予約からそれぞれ3回応答を得る | `fixed_delay_schedules_more_than_once`、`fixed_rate_schedules_more_than_once` |
| 255 × 2 | 宛先が止まると、停止後の最初の回だけが dead letter になり、それより後の回は予約しない。停止後の受信数が増えないことと、dead letter が1件で止まることを確かめる | `fixed_delay_stops_continuous_scheduling_if_receiving_actor_terminated`、`fixed_rate_stops_continuous_scheduling_if_receiving_actor_terminated`。ハンドルを捨てても止まらない不具合は [#1175](https://github.com/fraktor-io/fraktor-rs/issues/1175)（PR #1196）で直し、ハンドルを捨てた場合は `repeating_message_scheduler_mbt_test` で確かめる |
| 272 × 2 | 3回目の失敗を1件報告し、反復を停止する | `fixed_delay_stops_continuous_scheduling_if_task_throws_exception`、`fixed_rate_stops_continuous_scheduling_if_task_throws_exception`。系の既定の実行器が原因つきの Error を出すようにした（[#1176](https://github.com/fraktor-io/fraktor-rs/issues/1176)、PR #1203） |
| 288 × 2 | 初回または3回目の失敗を1件報告し、反復を停止する | `fixed_delay_stops_continuous_scheduling_if_task_throws_illegal_state_exception`、`fixed_rate_stops_continuous_scheduling_if_task_throws_illegal_state_exception`。Error の件数は [#1176](https://github.com/fraktor-io/fraktor-rs/issues/1176) で観測できるようにした |
| 319 × 2 | 初回の期限前に取り消すと実行は0回 | `fixed_delay_is_cancellable_during_initial_delay`、`fixed_rate_is_cancellable_during_initial_delay` |
| 335 × 2 | 初回の実行後、次の期限前に取り消すと実行は1回 | `fixed_delay_is_cancellable_after_initial_delay`、`fixed_rate_is_cancellable_after_initial_delay` |
| 351 × 2 | 初回の期限（90 ms）で1回実行したあとの取消を、1回通知する。初回の実行回数も確かめる。原典の2登録は同じ固定遅延 API を呼び、Rust は両 API を試す | `fixed_delay_notifies_callback_if_cancel_performed_after_initial_delay`、`fixed_rate_notifies_callback_if_cancel_performed_after_initial_delay` |
| 371 × 2 | `AllForOneStrategy(3, 1秒)` の下で再起動をまたいで同じ宛先へ反復配送を継続し、クラッシュの Error は1件だけ出る | `fixed_delay_picks_up_schedule_after_actor_restart`、`fixed_rate_picks_up_schedule_after_actor_restart` |
| 402 × 2 | 初回1秒、間隔300 ms の予約で3回目の配達時刻を測る | `fixed_delay_schedules_with_different_initial_delay_and_frequency`、`fixed_rate_schedules_with_different_initial_delay_and_frequency` |
| 425 | 固定レートは tick の粒度による遅れを補正する | `fixed_rate_adjusts_for_scheduler_inaccuracy` |
| 437 | 固定レートの実行間隔はタスクの実行時間ぶん延びない | `fixed_rate_not_affected_by_long_running_task` |
| 453 | 固定遅延はタスクが完了してから次の間隔を数える | `fixed_delay_keeps_delay_after_task_completed` |
| 705 | 固定レートの周期ゼロを `InvalidPeriod` で拒否する | `lars_fixed_rate_rejects_zero_interval` |
| 714 | 固定レートの負の周期を拒否する | 承認済みの除外 |
| 725 | 固定遅延の間隔ゼロを `InvalidPeriod` で拒否する | `lars_fixed_delay_rejects_zero_interval` |
| 734 | 固定遅延の負の間隔を拒否する | 承認済みの除外 |
| 767 × 2 | アダプター経由でも間隔ゼロを拒否し、配送しない | `lars_adapter_fixed_delay_rejects_zero_interval`、`lars_adapter_fixed_rate_rejects_zero_interval` |
| 776 × 2 | アダプター経由でも負の間隔を拒否する | 承認済みの除外2件 |

負の間隔4件は、2026-12-02 に `j5ik2o` が除外を承認している。Rust の `core::time::Duration` は負の値を表せない。 [承認記録](../../ledger/nodes.yaml)

## LightArrayRevolverScheduler 固有の設定と駆動

単独のスケジューラは `LightArrayRevolverScheduler::new` で作る。時刻と駆動を試す場合は `Clock` を差し替え、実行基盤も使う `SchedulerTick` から刻みや待機時間を観測できる。バケットへの格納方法とカウンターの表現は実装の詳細で、アサーションは配送の時刻、順序、回数、受理結果に置く。 [スケジューラの実装](../../crates/fraktor-actor-kernel/src/kernel/actor/scheduler/light_array_revolver_scheduler.rs)・[駆動ポート](../../crates/fraktor-actor-port/src/scheduler/scheduler_tick.rs)

| 原典行 | 観測する振る舞い | `scheduler_spec.rs` の試験 |
| --- | --- | --- |
| 180 | wheel 周期の整数倍の期限でも単発を実行する | `schedule_once_handles_timeouts_equal_to_multiple_of_wheel_period` |
| 480 | 単発では `tick × Int.MaxValue` を受理し、1 tick 長い予約を `DelayTooLong` で拒否する | `lars_schedule_once_rejects_tasks_scheduled_too_far_into_the_future` |
| 489 | 100万件を予約して500 ms 後に全件を取り消し、実行数と取消数の和が予約数に等しく、その後1秒は何も実行しない | `lars_schedule_once_survives_being_stressed_with_cancellation` |
| 524 | 別スレッドがゼロ遅延の投入を続ける間に、2バケットの wheel に終了時実行タスクを100万件登録する。閉じたあとに、実行された件数の合計が100万件であることを確かめる（時計が進むので、一部は閉じる前に実行される）。別スレッドの投入は合計で10回を超える。原典と同じく、登録の最中に何回進んだかは数えない。閉じるのは、別スレッドが10回を超えて進んだのを待ってから | `lars_schedule_once_survives_vicious_enqueueing` |
| 554 | 時計が一度に進んでも、期限を過ぎた複数のバケットから4件を配送し、次の待機は1 tick、そのあと半 tick になる | `lars_executes_multiple_jobs_at_once_when_expiring_multiple_buckets` |
| 569 | 駆動が5 tick 遅れても、取り込んだ予約を残り3 tick の期限まで発火させない | `lars_properly_defers_jobs_even_when_timer_thread_oversleeps` |
| 584 | 2バケットの wheel が周回しても4件を期限順に配送する | `lars_correctly_wraps_around_wheel_rounds` |
| 611 | 論理時計が符号付き64 bit の境界を越えても、4件を期限順に配送する | `lars_correctly_executes_jobs_when_clock_wraps_around` |
| 638 | tick が符号付き32 bit の境界を越えても、40件を期限順に配送する。境界は20件目の前後にくる | `lars_correctly_wraps_around_ticks` |
| 665 | 終了と予約が重なっても、受理した数だけ終了時に実行し、終了後は `SchedulerShutDown` で拒否する | `lars_reliably_rejects_jobs_when_shutting_down` |
| 688 | `close` は保留中の `TaskRunOnClose` だけを実行し、通常の単発は実行しない。2つを別のカウンターで数える | `lars_runs_task_run_on_close_when_scheduler_is_closed` |
| 747 × 2 | 反復予約の初回遅延も `tick × Int.MaxValue` を上限とする | `lars_fixed_delay_rejects_periodic_tasks_scheduled_too_far_into_the_future`、`lars_fixed_rate_rejects_periodic_tasks_scheduled_too_far_into_the_future` |
| 756 × 2 | 反復の間隔も `tick × Int.MaxValue` を上限とし、上限の設定でも初回は届く | `lars_fixed_delay_rejects_periodic_tasks_with_too_long_interval`、`lars_fixed_rate_rejects_periodic_tasks_with_too_long_interval` |
| 870 | 1 ns の tick を補正モードで渡すと、Windows では10 ms、それ以外では1 ms で起動する。補正の口は [#1174](https://github.com/fraktor-io/fraktor-rs/issues/1174)（PR #1204）で足した。起動中の警告の出し先のずれは [#1187](https://github.com/fraktor-io/fraktor-rs/issues/1187) で追う | `lars_adjusts_the_tick_duration_when_verification_failure_is_not_an_error` |
