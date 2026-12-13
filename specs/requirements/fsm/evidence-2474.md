# #2474 の FSM 検証

[要求台帳](links.yaml)のシナリオから Quint の run と Rust の再生をたどれる。Rust は正しい run を再生し、負の対照では同じ操作を実行して、変異が指定する観測値との最初の不一致を検査する。

## Full と負の対照

正しいモデルの検証は `quint-verify/` の登録に従う。変更した仕様について `bash scripts/check_pr.sh` が登録した Full の段数で不変条件を確かめる。

| 仕様 | Full の段数 | spark2 の実測 |
| --- | ---: | ---: |
| `fsm_logging` | 7 | 4.268 秒 |
| `fsm_timer_boundaries` | 6 | 4.517 秒 |
| `fsm_failed_initialize_timers` | 12 | 5.513 秒 |

実測は Quint 0.35.0、Apalache 0.62.4 の `[ok]` の秒数。待ち時間とコンテナの起動は含まない。計測したコミットは `7aff99929ac4df5a6951860057f55df8d8696228`。12 の変異が対象の不変条件を破った時間は 3.478〜4.151 秒だった。

既存の `fsm_timing` は main `2dd20be5e1` と同じ Full 6 段で、AMD は 43.702 秒、spark2 は 76.352 秒だった。この仕様と登録は本件の差分に含まれない。ホスト間の実測を追加仕様の換算には使わない。

下の表の変異は、正しい `step` と同じ遷移のうち対象を壊した遷移を選ぶ。各行について次のコマンドに仕様名、ステップ、不変条件、Full の段数を渡す。`[violation]` と対象の不変条件が出ることを確認する。

```sh
heavy-queue-quint-verify -- --main "$spec" --step "$step" \
  --invariant "$invariant" --max-steps "$full_steps" \
  "crates/fraktor-actor/specs/$spec.qnt"
```

| 穴 | 仕様 | 変異の run | 検証のステップ | 破れる不変条件 |
| --- | --- | --- | --- | --- |
| GAP-FSM-002 | `fsm_logging` | `bugIgnoresDebugSettingTest` | `stepIgnoresDebug` | `debugLinesMatchSettings` |
| GAP-FSM-003 | `fsm_logging` | `bugReadsNewestFirstTest` | `stepReadsNewest` | `rollingLogKeepsLatestBeforeHandling` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugSingleStaysInTableTest` | `stepSingleTable` | `singleLeavesTable` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugSingleFiresTwiceTest` | `stepSingleDuplicate` | `singleFiresOnce` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugRepeatLeavesTableTest` | `stepRepeatTable` | `repeatStaysInTable` |
| GAP-FSM-005 | `fsm_timer_boundaries` | `bugNamedInheritsSenderTest` | `stepWrongSender` | `namedDispatchMatches` |
| GAP-FSM-006 | `fsm_timer_boundaries` | `bugLongNamedArmsTest` | `stepLongNamed` | `longNamedNeverArms` |
| GAP-FSM-006 | `fsm_timer_boundaries` | `bugStateDelayCheckedEarlyTest` | `stepEarlyState` | `stateAppliedBeforeDelayCheck` |
| GAP-FSM-007 | `fsm_timer_boundaries` | `bugStopLeavesNamedDeadlineTest` | `stepStopNamed` | `stoppedNeverArms` |
| GAP-FSM-007 | `fsm_timer_boundaries` | `bugStopLeavesStateDeadlineTest` | `stepStopState` | `stoppedNeverFires` |
| GAP-FSM-008 | `fsm_failed_initialize_timers` | `bugKeepsTimersTest` | `stepKeepsEarlier` | `failedInitializeKeepsOnlyLaterTimers` |
| GAP-FSM-008 | `fsm_failed_initialize_timers` | `bugStopEndsLaterTimersTest` | `stepClearsLater` | `failedInitializeKeepsOnlyLaterTimers` |

## 原典と Rust の観測

- GAP-FSM-002・003 は `FSMActorSpec.scala:263-333` に対応する。設定の読み取り、処理前の記録、ログの並び順は `FSM.scala:963-1023` にある。Rust の再生は EventStream が出すデバッグ行と、状態関数が `get_log()` から読んで返信した履歴を取り込む。
- GAP-FSM-005 は `FSMTimingSpec.scala:77-100,131-140` に対応する。配送元の根拠は `FSM.scala:141-150,822-833` と `Scheduler.scala:151-158,291-298,355-358` の既定引数と、`ActorCell.scala:615-619` の noSender の扱いにある。Rust の再生はタイマー表、スケジューラの予約と、対象 FSM が処理時に読んだ送信元を照合する。
- GAP-FSM-006 の根拠は原典の実装にある。`LightArrayRevolverScheduler.scala:248-253` が上限を判定する。`FSM.scala:596-605` は予約に成功してから名前付きタイマーを表に載せ、`FSM.scala:886-912` は遷移通知と状態の更新を済ませてから状態タイマーを予約する。Rust の再生は上限ちょうどと 1 tick 超の予約、遷移通知、状態、例外を照合する。
- GAP-FSM-007 は `FSMActorSpec.scala:224-261` と `FSMTimingSpec.scala:55-62` に対応する。`FSM.scala:924-945` が停止時に予約を取り消す。Rust の再生は停止直後の名前付き予約と、停止後に仮想時計が両方の期限に達したときの死信を照合する。
- GAP-FSM-008 の根拠は原典の実装にある。`FSM.scala:700-702,885-890` は未定義の初期状態で終了処理に入り、`FSM.scala:933-945` はその時点のタイマーを解除して停止理由を記録する。その後も `FSM.scala:593-618` の開始と取消は有効で、`FSM.scala:924-945` の再度の終了処理は記録済みの停止理由により解除を繰り返さない。Rust の再生は構築を終えた時点と停止後の予約を読む。
