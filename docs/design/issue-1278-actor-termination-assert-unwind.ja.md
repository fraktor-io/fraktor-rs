# actor_termination.qnt に、system message の処理の中の assert の失敗と巻き戻しを足す（#1278）

[English](./issue-1278-actor-termination-assert-unwind.md) | 日本語

#1265 の続きである。#1265 の手の型（ロック区間・外部の呼び出し・再入・panic を独立した action に分け、修正前の振る舞いを `step` に入れない bug の action として置く）を、`crates/actor/kernel/specs/impl/actor_termination_impl.qnt` に当てる。

## 対象の bug

issue と #1265 の表は #1142 を挙げるが、#1142 は駆動 Future の中止の bug である（#1279 の設計文書の注記のとおり）。この経路の bug は #1150（停止していない子に届いた `Recreate`、PR #1173 で修正）である。この文書と仕様は #1150 を指す。#1265 の表も直した。

#1150 では、古い `Failed` の封筒で `Suspend` を飛ばされた子 c1 に、親 p の再起動が `Recreate` を送った。debug では `fault_recreate` の `debug_assert!` が panic し、`FatalOnUnwind` が系ごとプロセスを終えた。release では確かめが無く、c1 は停止していないまま再起動を続けた。どちらも c1 の失敗は親に届かなかった。

## 原典との対応

Pekko v2.0.0 の `faultRecreate` は、`preRestart` と `clearActorFields` の後に `assert(mailbox.isSuspended, ...)` を置く（`dungeon/FaultHandling.scala:113`）。`AssertionError` は `systemInvoke` の中で投げられ、`NonFatal` なので `handleInvokeFailure(Nil, e)` に回る（`ActorCell.scala:542-543`）。`handleInvokeFailure` は actor 自身と子を suspend し、親へ `Failed` を送る（`dungeon/FaultHandling.scala:215-234`）。

これまでの仕様は、この assert の失敗を `restartActor` の中で `failActorWith` に直につなぎ、投げる手と受ける手を1つの `runSysWith` にまとめていた。修正前の release の振る舞いは `RecreateUnsuspended` のモードが表していた。

## 足した action

| 手 | action | 状態 | `step` |
|---|---|---|---|
| `preRestart`・`clearActorFields` の後、assert が投げる | `runSysWith`（`restartActor` の停止していない枝） | `w.unwinding` に actor の名を残し、`w.g.thrown` に incarnation を足す | 入る |
| `systemInvoke` の catch が `handleInvokeFailure` を走らせる | `unwind(n, rd)` | `failActorWith(..., NonExceptionFailure, ...)`、`w.unwinding` を消す | 入る（`w.unwinding` が空でない間は、これだけを取る） |
| 確かめが無く、再起動の後半へ進む（修正前の release） | `assertBugGoesOnRestarting(n)` | 子の停止待ちか `finishRecreate` | 入らない |
| panic がプロセスを終える（修正前の debug） | `unwindBugEndsTheProcess(n)` | `w.unwinding` を消すだけで、失敗は誰にも届かない | 入らない |

名前は #1265 の設計（`unwind`）と、#1279 の bug の action の書き方（`<動詞>Bug<何が起きるか>`）にそろえた。`RecreateUnsuspended` のモードは消した。修正前の振る舞いは、モードではなく bug の action が表す。

巻き戻しの相は `Phase` や `Wait` の値ではなく、`World` の `unwinding` に置いた。`Phase` は fixture に写され再生が読むので、ほかの run の fixture を変えないためである。巻き戻しの間は `runSysWith` と `receive` を取らず、`settled` も偽にする。

`rd` は、巻き戻した actor が最上位のとき guardian が下す判断である。再生は `unwind` の段で、最上位の actor なら guardian の判断を台本に積む。

## 不変条件

`sysFailureReachesTheSupervisor`：system message の処理が投げた incarnation は、巻き戻しが済んでから、親の答え（`Recreate`、原因つきの `Resume`、`Terminate`、`SupervisorStop`）が届くまで、失敗を持つ（`failed` が空でないか、`FailedFatally`）。対象は `w.g.thrown` にあり、開いていて、巻き戻しの済んだ incarnation である。次の2つは対象から外れる。

- `handleSys` が `w.g.thrown` から外したもの。`Recreate`、原因つきの `Resume`、`Terminate`、`SupervisorStop` を処理したときに外れる。親の答えでなく外からの `stop` による `Terminate` でも外れ、子の終了を待つ間は開いたままでも検査しない（`handleTerminate` は `failed` に自分を記録する）。
- 閉じた incarnation。`finishTerminate` が `failed` を空にする。この不変条件が見るのは、actor 自身が失敗を持つこと（`failed` と `fatal`）だけである。親へ `Failed` を送ったことは見ない。`failed` を残したまま `tellFailure` の送信だけを失う変異は、この不変条件では捕まらない。

送ることは、ほかの2つで確かめる。

- 仕様：`unwind` が呼ぶ `failActorWith` が、perpetrator を記録してから `tellFailure` を呼ぶ。`aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest` は、`unwind` の後に p の system message の列が `[Failed({ ref: c1, kind: NonExceptionFailure })]` であることを `expect` で確かめる。
- Rust の再生：p が c1 の失敗を判断した後の状態（p の再起動と c1 の再起動の回数）を比べる。

## run

- `aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest`・`aNonExceptionFailureEscalatesByDefaultTest`・`resumeSiblingsWakesASiblingThatWaitsForItsDecisionTest`：投げた `sysStep` の後に `unwind` を足した。最初の run は、投げた直後（`w.unwinding == "c1"`、p にまだ `Failed` が無い）と巻き戻しの後を分けて確かめる。
- `assertBugGoesOnRestartingTest`（`recreateUnsuspendedRestartsTheSkippedChildTest` を置き換えた）と `unwindBugEndsTheProcessTest`：投げた後に bug の action を取り、`expect(not(sysFailureReachesTheSupervisor) and not(invariant))` で不変条件が破れることを示す。

`quint test` は 102 run すべて通る。`quint run --invariant=invariant` は 20 歩 10000 本と 40 歩 20000 本で違反なし。40 歩 20000 本のうち 8 本が巻き戻しの相に入った（手元）。bug の action を `step` の `unwind` の代わりに置いた写しは、どちらも 40 歩 50000 本の `quint run` で違反を返し、その種で `sysFailureReachesTheSupervisor` を破る（手元）。

`quint verify` には足していない。この仕様はもともと `quint-verify.json` に無い。CI の確かめは `scripts/quint-check-specs.sh` の `quint test` と `quint run` である。手元で `quint verify`（quint 0.35.0）を試したが、どちらも Apalache が仕様を受け付けずに止まった。

- 仕様のまま：run の読み込みで `Input was not a valid representation of the QuintIR` になった。
- run を除いた写し（`--max-steps=3`）：`Expected a constant integer expression. Found: Cardinality(...)` になった。子の集合の大きさのように、定数でない集合の大きさを使う所が多い。

`quint verify` で確かめるには、仕様を Apalache の受け付ける形に書き直す必要がある。違反に要る歩数も 19 ある。どちらもこの issue の範囲を越えるので、`quint verify` の代わりに次のものを置いた。

- `expect(not(invariant))` の run。
- bug の action を `step` に入れた写しの `quint run`。
- Rust の負の対照。

## 再生と負の対照

再生は `crates/actor/kernel/src/kernel/executor/stage4a/actor_termination_mbt_test.rs` である。Rust の系は、assert の失敗とその巻き戻しを `fault_recreate` の1回の呼び出し（mailbox の1回の run）の中で走らせる。再生は `unwind` と2つの bug の action を系自身の仕事として扱い、何も駆動しない。比べるのは、仕様が止まった状態（次の入力の前と終わり）だけである。

負の対照は、bug の action を含む2つの run を、それぞれ変異の fixture（`actor_termination_assert_bug_goes_on_restarting_traces.json`・`actor_termination_unwind_bug_ends_the_process_traces.json`、仕様の書き換えは無い）として再生する。どちらも bug の action の段（状態 19）で、c1（変異は停止も失敗も無い）と、そのあと系が既定の判断で上へ送った p・guardian・通知で実装と違う。

修正前：`fault_recreate` の停止の確かめ（`if !mailbox.is_suspended()`）を外した release の形では、正の再生は `aStaleFailedEnvelopeSkipsSuspendAndRecreatesUnsuspendedTest` の終わりで落ち、負の対照は系が `assertBugGoesOnRestartingTest` を再生して落ちた（手元）。debug の形（`debug_assert!`）は試験のプロセスごと終わる（#1150 の再現のとおり）。

## 範囲の外

`preRestart` の panic は #336 の `preOk` として仕様にあり、Pekko はそれを `PreRestartException` として記録して再起動を続ける（`dungeon/FaultHandling.scala:104-114`）。actor の失敗にはならないので、この不変条件の対象ではない。`postStop` の panic は `finishTerminate` が捕まえて publish し、後の手を続ける（`dungeon/FaultHandling.scala:247-276`）。これも actor の失敗として監督へ届くものではない。`faultCreate` の assert（`:158`）は #1150 の設計のとおり写していない。
