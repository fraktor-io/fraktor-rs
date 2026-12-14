# FSM の Stash 結合と `nextStateData` ライフサイクルの Quint 拡張（#1546）

[English](./issue-1546-fsm-stash-qnt.md) | 日本語

固定の原典：Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。
- `actor/src/main/scala/org/apache/pekko/actor/FSM.scala`（`nextStateData` L719–725、`makeTransition` L886–914）
- `actor-tests/src/test/scala/org/apache/pekko/actor/FSMTransitionSpec.scala`（L143 `make previous and next state data available in onTransition`、L180 `not leak memory in nextState`）
- `actor-tests/src/test/java/org/apache/pekko/actor/AbstractFSMWithStashActorTest.java`（L34–82 `canCreateFSMWithStash`）

## 方針

既存の `crates/fraktor-actor/specs/fsm_transition.qnt`（`quint-verify/fsm_transition.json` 登録済み）を拡張し、既存の遷移リスナー契約（`subscribe`・`unsubscribe`・`stopListener`・`processNotice`・`tick`・`stay`）を保ったまま以下を追加した：

1. **`stateData` / `nextStateData` のライフサイクル**（`FSM.scala:719-725, 893-899`）：
   - `tick`・`unstashAndGoto` で `onTransition` 中に観測した `(transitionPrevData, transitionNextData)` を記録し、遷移終了時には必ず `nextStateData' = NoData` へクリアする。
   - `stay`・`stashWork` では `onTransition` を走らせず、`nextStateData` は `NoData` のまま。
2. **FSM と Stash の結合**（`AbstractFSMWithStashActorTest.java:34-82`）：
   - `stashWork`：開始状態（`state == 0`）で `stash()` + `stay()` を行う（状態空間抑制のため退避上限 2）。
   - `unstashAndGoto`：`state == 0` かつ `stash.length() > 0` で `unstashAll()` + `goto(1)` を行い、退避列を FIFO のまま `mailbox` 先頭へ移して新状態（`state == 1`）へ遷移する。
   - `deliverUnstashed`：`mailbox` 先頭の退避メッセージを現在の `state` で配送する。Pekko の `unstashAll()` はメールボックス先頭へ戻すため、`tick`・`stay`・`stashWork` は `mailbox.length() == 0` でガードし、退避済みメッセージが後続の外部メッセージより先に新状態で処理されることを表す。

## 追加した不変条件

既存の 5 不変条件に加え、以下 4 条件を `invariant` へ組み込んだ：
- `nextStateDataClearedAfterTransition`：遷移後の状態では常に `nextStateData == NoData`（メモリリーク防止）。
- `onTransitionSawPrevAndNextData`：`tickLast` 直後は `transitionPrevData != transitionNextData` かつ `transitionNextData == stateData`。
- `unstashedDeliveredInNewState`：退避メッセージが旧状態（`0`）で配送されたことはない（`not(deliveredInOldState)`）。
- `pendingUnstashedOnlyInNewState`：未配送の退避メッセージが存在する間は `state == 1`。

## テストと負の対照

- 正のテスト 5 本：`stopThenTickThenProcessTest`・`stayDoesNotNotifyTest`・`subscribeStoppedListenerTest`・`nextStateDataLifecycleTest`・`stashAndUnstashAllOnTransitionTest`（全 9 アクションの到達 witness 付き）。
- 負の対照 4 本：
  1. `bugStayNotifiesTest`（既存：`stay` で通知してしまう欠陥）
  2. `bugKeepsStoppedListenerTest`（既存：停止リスナーを残す欠陥）
  3. `bugNextStateDataLeakTest`（新規：遷移後に `nextStateData` を `SomeData` のまま残す欠陥 → `nextStateDataClearedAfterTransition` 違反）
  4. `bugUnstashInOldStateTest`（新規：退避メッセージを旧状態 `0` で処理してしまう欠陥 → `unstashedDeliveredInNewState` 違反）

## 登録

- `quint-verify/fsm_transition.json`（既存・1 件 1 ファイル）を継続使用（`spec`・`main`・`invariant` 変更なし）。
- `ledger/mbt-targets/` には足さない。#1546 の受け入れ条件は `ledger/mbt-targets/` への登録も挙げているが、この作業の指示（coordinator、2026-12-07）では、`ledger/mbt-targets/` に足すのは、再生で bug が見つかったときの `bug-<N>.json` だけとしている。この PR の再生では bug は見つからなかった。`test-1539.json` は、この指示より前に入ったもの。

## 見直しと MBT への接続（claude / claude-opus-5-5）

- **恒真でないか**：追加の不変条件のうち `nextStateDataClearedAfterTransition` と `unstashedDeliveredInNewState` は、正しい手では常に成り立ち、バグの action（`tickBugLeaksNextData`・`unstashBugOldState`）でだけ破れる。そのため、quint test の負の対照の run に加え、Rust の再生でも、この2つの action を `tick`・`unstashAndGoto` に差し替えた変異を退けることを確かめた（下記）。
- **本番の関数との対応**：fraktor の `Fsm` は、遷移の次のデータを `on_transition_with_data` の引数として渡し、遷移のあとは持たない。`ActorContext::stash`・`unstash_all` は、退避したメッセージを mailbox の先頭へ戻す。
- **仕様の直し（#1546 の見直し）**：再生では、退避から戻したメッセージを `run_one` で1通ずつ渡し、listener の停止の知らせを `run_until_idle` で処理する。そのため、知らせと戻したメッセージが同時に待つと、知らせの処理が戻したメッセージまで渡してしまう。そこで、両方が同時に待つ経路をモデルから外した。戻したメッセージが待つ間は、`stopListener` と、止まった listener への `subscribe` を取らない。知らせが待つ間は、`unstashAndGoto` を取らない。原典では、知らせ（system message）は戻したメッセージより先に処理されるので、外した経路の振る舞いは原典の順と食い違わない。
- **購読と購読の解除の順（PR #1718 のレビュー）**：原典の `SubscribeTransitionCallBack`・`UnsubscribeTransitionCallBack` は、FSM が受ける普通のメッセージ（FSM.scala:834-848）なので、先頭へ戻したメッセージのあとに処理される。以前の仕様は、生きている listener への `subscribe` と `unsubscribe` を、戻したメッセージが待つ間も取っていた。`tick`・`stay`・`stashWork` と同じく、`mailbox` が空のときだけ取るようにし、冒頭の要件にも書いた。
- **旧状態での再処理の観測（PR #1718 のレビュー）**：以前の再生は、状態0で受けた `Work` を退避するだけで記録しなかった。そのため「旧状態で処理した」は Rust 側で常に偽で、変異 `unstash-in-old-state` は、モデルが直接立てた真との比較だけで退けていた。`Work` に送るたびの番号を持たせ、状態0で、一度退避した `Work` をもう一度受けたら、旧状態での再処理として記録する。初めての退避は記録しない。`"go"` が状態を変えずに `unstash_all` する機械にすると、正の再生が食い違うことを確かめた。
- **検査の大きさ**：Apalache は 5 手で約9秒、8 手で約18秒（`quint-verify/fsm_transition.json` の上限 60 秒・90 秒の半分を下回る）。quint-connect の乱択（seed 0x194、200 本×30 手）では、`stashWork` が195本、`unstashAndGoto` が118本、`deliverUnstashed` が69本の trace に現れる。

### Rust の再生

既存の `crates/fraktor-actor-kernel/src/kernel/actor/fsm_transition_mbt_test.rs`（quint-connect）を広げた。機械のデータを `Arc<i32>` にし、遷移で他方の数に替える。`Work(n)` は状態0で退避して `stay`、状態1で受けた番号と状態を記録する。`"go"` は `unstash_all` して状態1へ移る。次の値を比べる。

- `on_transition_with_data` が最後に見た前後のデータ
- 次のデータが遷移のあとも残るか（次のデータの強い参照が、機械の今のデータのほかにもあるか）
- 状態1で受けた退避メッセージの列
- 状態0で受けたことがあるか

変異は既存の2つに次の2つを足した。

- `next-state-data-leaks`（`tick` を `tickBugLeaksNextData` に）
- `unstash-in-old-state`（`unstashAndGoto` を `unstashBugOldState` に）

登録は `mbt-replays/fsm-transition.json`・`fsm-transition-mutants.json`（CI の quint ジョブの quint-connect MBT）。
