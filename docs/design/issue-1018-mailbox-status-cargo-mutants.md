# #1018 MailboxStatus の cargo-mutants 計測

PR 差分の自動実行と定時の全体計測を検討するため、`MailboxStatus` の1ファイルを調べた。Quint の再生を加えると、通常試験で見逃した5件を検出した。前回の `CounterMatrix` では再生を加えても検出件数は同じだった。 [#1018](https://github.com/fraktor-io/fraktor-rs/issues/1018) · [#1007 の実測](issue-1007-cargo-mutants.md)

## 77件の検出結果と実行時間

両設定で生成された変異の名前と差分はすべて一致し、6ジョブとも変異なしの基準が成功した。 [再計測の run](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615)

| 試験 | 生成 / 検査 | caught | missed | timeout | unviable | 起動から終了 | ランナー時間の合計 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 通常 | 77 / 77 | 63 | 7 | 7 | 0 | 32分03秒 | 70分36秒 |
| Quint 再生付き | 77 / 77 | 68 | 2 | 7 | 0 | 39分39秒 | 89分49秒 |

`caught` は試験プロセスの失敗、`missed` は成功、`timeout` は時間切れ、`unviable` は変異を入れた状態でのコンパイル失敗。最初のジョブ開始から最後の終了までは、通常試験が31分08秒、Quint 再生付きが38分45秒だった。6ジョブすべての終了までの待ち時間は39分39秒、ランナー時間の合計は160分25秒だった。

下表の時間はすべて秒。各シャードで基準をビルドして試験した。変異のビルドと試験は、シャード内の全変異について各フェーズの時間を合計した。

| 試験 | シャード | 基準のビルド | 基準の試験 | 変異のビルド計 | 変異の試験計 | cargo-mutants 全体 | ランナー時間 | 成果物 |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| 通常 | [0/3](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/job/145031768227) | 127.04 | 0.35 | 1161.44 | 157.84 | 1447.74 | 1473 | [通常 0](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/artifacts/15840996704) |
| 通常 | [1/3](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/job/145031768359) | 97.83 | 0.30 | 944.68 | 709.41 | 1753.31 | 1775 | [通常 1](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/artifacts/15840972610) |
| 通常 | [2/3](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/job/145031767821) | 104.35 | 0.30 | 847.72 | 6.50 | 959.81 | 988 | [通常 2](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/artifacts/15840505459) |
| Quint 再生付き | [0/3](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/job/145031768488) | 101.96 | 13.14 | 943.43 | 455.88 | 1515.32 | 1536 | [再生付き 0](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/artifacts/15840052577) |
| Quint 再生付き | [1/3](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/job/145031768312) | 120.69 | 18.43 | 1179.90 | 888.47 | 2208.57 | 2239 | [再生付き 1](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/artifacts/15841383640) |
| Quint 再生付き | [2/3](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/job/145031768298) | 124.67 | 19.82 | 1005.59 | 440.06 | 1591.09 | 1614 | [再生付き 2](https://github.com/fraktor-io/fraktor-rs/actions/runs/47330234615/artifacts/15840256820) |

両設定で最も時間を使った工程は、変異ごとの再ビルドだった。再ビルドの合計は通常試験で2953.84秒、Quint 再生付きで3128.92秒で、cargo-mutants 全体の実行時間に占める割合は71%と59%だった。変異の試験フェーズの合計は、通常試験で873.76秒、再生付きで1784.41秒だった。時間切れ以外の70件での中央値は0.30秒と17.62秒だった。77件を検査した run は各設定1回で、時間はランナーごとの再ビルドやキューの待ち時間でも変わる。

7件の時間切れは両設定で同じ変異だった。該当箇所は30行の2件、85行の4件、98行で `can_be_scheduled()` が常に `true` を返す1件。どのログにも `FAILED` があり、複数の送信側を使う `a_mailbox_on_std_locks_handles_every_message_from_many_senders_once` が60秒を過ぎても実行中だった。試験プロセスは75秒で打ち切られ、cargo-mutants は `timeout` と記録した。7件の検出結果は保留し、並行試験の期限は #1031 で追跡する。 [#1031](https://github.com/fraktor-io/fraktor-rs/issues/1031)

## 通常試験で見逃した7件の内訳

| 通常試験の `missed` | 件数 | 判定の根拠 |
|---|---:|---|
| 63行の `is_scheduled()` が常に `false` を返す | 1 | 開いているメールボックスで予約が成功すると、スケジュール済みビットが立つ。元の問い合わせは `true` を返し、変異は `false` を返す。 |
| 79行の `suspend_count()` が定数0、定数1、剰余、積を返す | 4 | 状態語 `8` の中断回数は1で、定数0・剰余・積への変更はそれぞれ0、0、64を返す。状態語 `0` では定数1が差を生む。 |
| 30行と112行のビット OR を XOR に置き換える | 2 | 30行の `SCHEDULED` と `HAS_SYSTEM_MESSAGES` はそれぞれ2と4。112行の `CLOSED` と `SCHEDULED` は1と2。どちらの組も立っているビットが重ならず、OR と XOR が同じマスクになる。 |

通常試験は状態語から予約済みビットと中断回数を直接読み取ってモデルと照合する。Quint の再生はスナップショットを取るときに `is_scheduled()` と `suspend_count()` を呼ぶ。その2つのメソッドを変えた5件では、`mailbox_scheduling_mbt` と `mailbox_scheduling_mbt_rejects_each_mutant` が失敗した。`executor_value` にも `suspend_count()` の値を検査する試験がある。今回選んだのは `kernel::dispatch::mailbox` に一致する試験だ。 [通常試験](../../crates/fraktor-actor/src/kernel/dispatch/mailbox_status_test.rs#L136-L175) · [Quint の再生](../../crates/fraktor-actor/src/kernel/dispatch/mailbox_scheduling_mbt_test.rs#L280-L297) · [executor の試験](https://github.com/fraktor-io/fraktor-rs/blob/c2a952b2c5a26e217b8d8112459a0a5a9c61ca78/crates/fraktor-actor/src/kernel/executor/executor_value_test.rs#L4860-L4886)

再生付きの `missed` は、等価なマスクの変更2件だった。両設定の `missed` は全件を差分とログで確認し、判定できなかった `missed` は0件だった。

## 基準で実行された試験

通常試験の3シャードは、基準で同じ38件が成功し、Quint を使う4件を `ignored` と記録した。再生付きの3シャードは、通常の38件と次の4件がすべて成功した。試験名は共通の `kernel::dispatch::` を省いて示す。

- `mailbox::tests::routed_startup_mbt_test::routed_startup_detects_both_pre_fix_paths`
- `mailbox::tests::routed_startup_mbt_test::routed_startup_matches_quint`
- `mailbox_status::tests::mailbox_scheduling_mbt_test::mailbox_scheduling_mbt`
- `mailbox_status::tests::mailbox_scheduling_mbt_test::mailbox_scheduling_mbt_rejects_each_mutant`

<details>
<summary>通常試験のログに記録された38件</summary>

```text
mailbox::tests::a_team_keeps_its_shared_queue_when_a_member_closes
mailbox::tests::an_envelope_is_dropped_outside_the_gate_when_the_priority_function_panics
mailbox::tests::closing_a_mailbox_with_its_own_queue_hands_back_what_it_held
mailbox::tests::closing_one_member_leaves_the_shared_queue_to_the_other
mailbox::tests::issue533_open_unwind_releases_the_large_buffer_after_its_last_message
mailbox::tests::mailboxes_with_their_own_queues_turn_away_what_comes_after_closing
mailbox::tests::routed_startup_mbt_test::enqueue_before_scheduling_invalidates_an_older_empty_observation
mailbox::tests::send_first_schedules_mailbox_on_partial_bounded_enqueue_and_skips_when_all_refused
mailbox::tests::the_priority_function_runs_outside_the_gate
mailbox_run::tests::a_deadline_of_duration_max_does_not_overflow
mailbox_run::tests::a_deadline_under_one_millisecond_counts_as_none
mailbox_run::tests::a_message_that_comes_during_the_last_receive_runs_again
mailbox_run::tests::a_run_handles_at_most_the_throughput_and_asks_to_run_again
mailbox_run::tests::a_run_stops_taking_messages_after_the_deadline
mailbox_run::tests::a_run_without_the_actor_in_its_slot_panics
mailbox_run::tests::a_suspended_mailbox_handles_only_system_messages_until_resumed
mailbox_run::tests::a_system_message_sent_during_receive_goes_before_the_next_message
mailbox_run::tests::a_throughput_of_zero_counts_as_one
mailbox_run::tests::close_cell_race::concurrent_close_before_cell_acquire_does_not_panic
mailbox_run::tests::close_cell_race::concurrent_close_before_cell_return_does_not_reinsert_cell
mailbox_run::tests::close_cell_race::reservation_tracker_distinguishes_schedule_clone_from_again_move_and_drop
mailbox_run::tests::single_system::issue533_a_single_invocation_closes_with_its_new_arrivals_still_queued
mailbox_run::tests::single_system::issue533_closed_unwind_after_a_single_invocation_leaves_no_run_or_tail
mailbox_run::tests::single_system::issue533_new_system_messages_during_a_single_invocation_run_before_normal
mailbox_run::tests::single_system::issue533_open_unwind_after_a_single_invocation_reschedules_only_its_new_arrivals
mailbox_run::tests::single_system_allocation::issue533_warmed_single_message_enqueue_reuses_the_queue_allocation
mailbox_run::tests::std_locks::a_mailbox_on_std_locks_handles_every_message_from_many_senders_once
mailbox_run::tests::terminate_closes_the_mailbox_and_the_run_stops
mailbox_run::tests::the_actor_is_put_back_when_receive_panics
mailbox_run::tests::unwind::a_panic_among_system_messages_raises_the_flag_again
mailbox_run::tests::unwind::a_panic_in_receive_clears_the_bit_and_hands_the_rest_to_the_dispatcher
mailbox_run::tests::unwind::a_panic_in_receive_leaves_the_mailbox_free_to_be_reserved
mailbox_run::tests::unwind::a_run_handed_over_after_the_stop_took_the_runs_is_refused
mailbox_run::tests::unwind::a_run_of_a_closed_mailbox_does_not_take_the_actor
mailbox_run::tests::unwind::issue323_open_unwind_runs_the_old_system_tail_before_a_new_arrival
mailbox_run::tests::waiting_system_messages_go_before_the_first_normal_message
mailbox_status::tests::every_short_sequence_matches_the_spec
mailbox_status::tests::random_long_sequences_match_the_spec
```

</details>

## 手で選んだ3つの退行に近い自動変異

`mailbox_scheduling_mbt_rejects_each_mutant` は、3種類の壊れた Quint モデルからトレースを作る。Rust で再生し、各モデルが変えた状態項目に最初の差が出ることを確かめる。 [負の対照の実装](../../crates/fraktor-actor/src/kernel/dispatch/mailbox_scheduling_mbt_test.rs#L409-L450)

| 手で選んだ退行 | 試験が見る差 | 自動変異で変わる挙動 |
|---|---|---|
| `submits-twice`。予約済みでも再び登録する。 | 登録数 `submitted` | 112行でマスクを作る OR を AND にすると、マスクは `1 & 2` で0になる。予約済みでも閉じた後でも `set_as_scheduled()` が成功を返す。 |
| `resume-below-zero`。`Resume` で中断回数の下限を外す。 | 開いているメールボックスの `suspend_count` | 158行の `<` を `>` にすると、状態語が0でも減算し、試験用ビルドでアンダーフローする。2回中断した状態語 `16` では減算を省く。 |
| `suspended-runs-for-messages`。中断中でも通常メッセージでスケジュールする。 | 送信側・登録側・実行側のフェーズ | 101行の `>=` を `<` にすると、中断中に通常キューを読む。中断していないときはシステムキューだけを読み、通常メッセージだけのスケジュールも妨げる。 |

3件とも両設定で `caught` だった。短い状態列の試験は、112行の変更を `SetAsScheduled` の2回目で、158行の変更を `Resume` の減算のアンダーフローで検出した。101行の変更では、閉鎖も中断もしていないメールボックスに通常メッセージだけを与えたとき、スケジュール可能かどうかの答えが食い違った。自動変異のうち、手で選んだ退行と同じ条件だけを変えるものは0件だった。 [変異元の実装](https://github.com/fraktor-io/fraktor-rs/blob/c2a952b2c5a26e217b8d8112459a0a5a9c61ca78/crates/fraktor-actor/src/kernel/dispatch/mailbox_status.rs#L93-L164)

## 裁定は変更行に限定した手動の試行

2026年12月4日の裁定で、非必須の手動ブランチ CI で変更行に限定した計測を試すことを決めた。実際の PR から選んだ `CounterMatrix` の短い差分と、`MailboxStatus` の代表的な差分を固定する。各ケースで対象ファイルの指定と `--in-diff` を併用する。`CounterMatrix` は通常試験、`MailboxStatus` は Quint 再生付きで実行する。 [cargo-mutants の差分指定](https://mutants.rs/in-diff.html)

各ジョブの上限は30分。変異の処理を早めに打ち切り、成果物を保存する時間を確保する。選んだ変異数、判定した数、未完了の数、検査とジョブにかかった時間を記録する。PR での自動起動は実測後に判断する。定時の全体計測は保留する。 [次の試行 #1046](https://github.com/fraktor-io/fraktor-rs/issues/1046)

#1007 の `CounterMatrix` は通常試験と Quint 再生付きでともに34件を検出した。ランナー時間はそれぞれ12分47秒と18分44秒だった。今回の `MailboxStatus` は Quint 再生付きでさらに5件を検出した。既存の Quint、手で選んだ負の対照、既知の退行の再生は引き続き使う。 [#1007 の実測](issue-1007-cargo-mutants.md#変異の件数と時間)

## 1設定1ジョブの初回は40分の上限に達した

初回の SHA は `5286a2bda18acfca0f1b23aac32d0926d0978ca7`。両設定とも77件を生成した。通常試験は37件まで検査が進み、24件が `caught`、6件が `missed`、7件が `timeout` だった。Quint 再生付きは40件まで検査が進み、32件が `caught`、1件が `missed`、7件が `timeout` だった。両設定の基準は成功し、`unviable` は0件だった。起動から両ジョブの終了まで45分35秒、ランナー時間の合計は80分32秒だった。 [初回の run](https://github.com/fraktor-io/fraktor-rs/actions/runs/47323825688) · [通常試験の成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47323825688/artifacts/15838398065) · [Quint 再生付きの成果物](https://github.com/fraktor-io/fraktor-rs/actions/runs/47323825688/artifacts/15838082918)

## 計測方法

対象は `crates/fraktor-actor/src/kernel/dispatch/mailbox_status.rs`。通常試験と Quint 再生付きの各設定で、変異を3シャードに分けて実行した。6ジョブとも probe ブランチの `c2a952b2c5a26e217b8d8112459a0a5a9c61ca78` を使った。ツールは Rust と Cargo 1.100.0、cargo-mutants 27.1.0、Quint 0.35.0、Rust evaluator v0.8.0。 [試行の workflow](https://github.com/fraktor-io/fraktor-rs/blob/c2a952b2c5a26e217b8d8112459a0a5a9c61ca78/.github/workflows/ci.yml#L411-L495)

各ジョブは Ubuntu x86_64 の4 CPU ランナーで `CARGO_BUILD_JOBS=2` と `CARGO_INCREMENTAL=1` を設定した。cargo-mutants は `--in-place` で変異を1件ずつ検査する。変異なしの基準と各変異に、同じ `fraktor-actor` の `--locked --lib --features std` と試験フィルタ `kernel::dispatch::mailbox` を使う。Quint 再生付きのジョブでは libtest に `--include-ignored` を渡す。ビルドの時間上限は1回480秒、試験は75秒、計測ステップは55分、ジョブは60分とした。

生成した変異は `mutants.json`、基準と変異のフェーズ時間は `outcomes.json`、実行された試験名と結果は `mutants.out/log/` で照合した。cargo-mutants 全体の時間は `/usr/bin/time -p` の `real`、ランナー時間は GitHub Actions の `started_at` から `completed_at` までを使った。起動からの待ち時間は run の `created_at` から最後のジョブ終了までを指す。

```sh
gh workflow run ci.yml -R fraktor-io/fraktor-rs --ref probe/1018-mailbox-status-shards -f jobs=cargo-mutants
gh run download 47330234615 -R fraktor-io/fraktor-rs --pattern 'cargo-mutants-mailbox-status-*'
```
