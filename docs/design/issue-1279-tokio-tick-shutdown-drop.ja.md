# tokio_tick_shutdown.qnt に、駆動 Future の drop が走らせる終了と同じ worker の待ちを足す（#1279）

[English](./issue-1279-tokio-tick-shutdown-drop.md) | 日本語

#1265 の続きである。#1265 の手の型（ロック区間・外部の呼び出し・再入・panic を独立した action に分け、修正前の振る舞いを `step` に入れない bug の action として置く）を、`crates/actor/adaptor-tokio/specs/interface/tokio_tick_shutdown_contract.qnt` に当てる。

## 対象の bug

issue と #1265 の表は #1150 を挙げるが、#1150 は `Recreate` の bug である。この経路の bug は #1142（駆動 Future を中止したときの終了処理を runtime worker から切り離す、#1152 で修正）である。この文書と仕様は #1142 を指す。

#1142 では、idle 待機中の `ActorSystem::drive_async` の Future を中止すると、Future の drop が系を drop し、系の drop が終了と終了 callback を同じ worker の上で走らせた。callback が同じ current-thread runtime の別 task の返信を待つと、その task は worker が空かないので動けず、worker が止まった。

## 原典との対応

Pekko v2.0.0 の `terminate()` は終了を始めてすぐ戻る（`ActorSystem.scala:1120-1134`）。終了 callback は `TerminationCallbacks` が `andThen` でつなぎ、系の dispatcher（`ExecutionContext`）の上で走る（`ActorSystem.scala:1335-1363`）。callback は `terminate()` を呼んだスレッドでは走らない。`handOffTermination` はこれに当たる。

駆動 Future の drop と、それを drop する tokio の worker は、原典に当たる行が無い。Pekko の系は dispatcher のスレッドで動き、利用者が中止できる駆動の Future を持たない。fraktor は利用者の runtime の上で系を駆動するので、Future の drop が終了の入口の1つになる。仕様はこの入口を `cancelIdleDrive` に置き、終了をどこで走らせるかを次の手に分けた。

## 足した action

名前は #1265 の設計（`docs/design/issue-1265-qnt-lock-reentry-panic.md`、#1297）と、#1280 の `repeating_message_scheduler.qnt` の書き方にそろえた。bug の action は `<動詞>Bug<何が起きるか>` とし、`step` に入れない。

| 手 | action | 相の移り | `step` |
|---|---|---|---|
| 駆動 Future の中止（drop） | `cancelIdleDrive` | `ActorIdle` → `Dropped` | 入る |
| 終了を別の実行文脈へ渡す | `handOffTermination` | `Dropped` → `CallbackRunning`（`callbackOnWorker: false`） | 入る |
| drop がその場で終了を走らせる（修正前） | `dropBugTerminatesInline` | `Dropped` → `CallbackRunning`（`callbackOnWorker: true`） | 入らない |
| callback が同じ runtime の別 task の返信を待つ | `awaitReply` | `CallbackRunning` → `AwaitingReply` | 入る |
| 返信 task が返信する | `replyToCallback` | `AwaitingReply` → `CallbackReplied`（worker が空いているときだけ） | 入る |
| callback が終わる | `finishCallback` | `CallbackReplied` → `Finished` | 入る |

`InlineDrop` のモードと `initInlineDrop` は消した。修正前の振る舞いは、モードではなく bug の action が表す。

## 不変条件

`cancellationKeepsWorkerFree`：callback が返信を待つ間（`AwaitingReply`）、callback は worker の上にいない。返信 task は worker で動くので、この条件が保たれるうちは返信 task が進み、終了が完了する（`replyToCallback` と `finishCallback` が取れる）。名前は `ledger/mbt-targets.json` の bug-1142 の行が指すものをそのまま残した。

## run

- `abortIdleDriveTest`：`cancelIdleDrive`、`handOffTermination`、`awaitReply`、`replyToCallback`、`finishCallback` の順に進み、`Finished` で終わる。
- `inlineDropBlocksReplyTest`：`cancelIdleDrive`、`dropBugTerminatesInline`、`awaitReply` の順に進み、`expect(not(cancellationKeepsWorkerFree) and not(invariant))` で不変条件が破れることを示す。

`quint-verify.json` にこの仕様を足した。これまで `quint verify` の対象ではなかった。`abortIdleDriveTest` が7状態なので、`max_steps` は8にした。`dropBugTerminatesInline` を `step` に入れた写しでは、`quint verify` が4状態目で `invariant` の違反を返す（手元）。

## 再生と負の対照

再生は `crates/actor/bundle/tests/port_contract/tick_shutdown_replay.rs` の `replay_idle_abort` である。

- `cancelIdleDrive` は `driver.abort()` だけを呼ぶ。current-thread runtime では、試験の task が譲るまで Future は drop されない。
- `handOffTermination` と `dropBugTerminatesInline` は、callback が走り始めたスレッドを受け取り、worker かどうかを `callbackOnWorker` と比べる。違えば、その段を食い違いとして返す。
- `awaitReply` は、callback の結果がまだ出ていないこと（返信を待っていること）を確かめる。
- `replyToCallback` は同じ runtime の別 task から返信し、`finishCallback` は callback が `Ok` で終わることを確かめる。

負の対照は、bug の action を含む `inlineDropBlocksReplyTest` を同じ fixture から再生し、実装が `dropBugTerminatesInline` の段で `callbackOnWorker: false` を観測して退けることを確かめる。#1265 の設計は負の対照に fixture の変異（`Mutant`）を使うが、この仕様は既存の負の対照（`returnsBeforeJoinTest`・`losesWakeTest`・`inlineDropBlocksReplyTest`）を同じ fixture の run として持ち、台帳の bug-1142 の行がその run と fixture のキーを指す。変異の fixture に移すとキーが変わり、記録した CI の証跡と合わなくなるので、run のまま残した。

修正前：`DrivenSystem` の drop を `detached_drop(system)` から系をその場で drop する形に戻すと、正の再生は `handOffTermination` の段で callback が worker にいることを観測して落ちる。負の対照も、callback が worker の上で返信を待ちきれずに終わるため、`awaitReply` の段で落ちる（手元で確かめた）。
