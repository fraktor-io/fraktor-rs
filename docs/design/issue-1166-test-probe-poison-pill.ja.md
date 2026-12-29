# #1166 TestProbe の PoisonPill による停止

[English](./issue-1166-test-probe-poison-pill.md) | 日本語

[#1166](https://github.com/fraktor-io/fraktor-rs/issues/1166) の直し方を記録する。#203 の子 D（`CoordinatedShutdownSpec` のケース 27〜31）は、`TestProbe.ref` を watch して `PoisonPill` を送り、`Terminated` を受け取る前提で書かれている。

## 原典と現行の照合

| 観測 | Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`） | fraktor-rs `main`（`12e34ae9f0`） |
| --- | --- | --- |
| probe の ref | `TestProbe` は `TestKit` を拡張し、`ref` は `testActor` を返す。`testActor` は calling-thread dispatcher の通常の `TestActor` で、`systemActorOf` で作る（`TestKit.scala:117-150・188-198・1007-1046`） | `TestKitBase::new` が `WeakActorSystem::function_ref` で `/system/<name>` の function ref を作る。`TestKit` も同じ経路を通る |
| `PoisonPill` | `ActorCell.autoReceiveMessage` が `self.stop()` を呼ぶ（`ActorCell.scala:587-599`）。`TestActor.receive` に渡らない | function ref のハンドラーが `TestActor::receive` に渡し、受信キューに積む |
| watch | 止まった `TestActor` の watcher に `Terminated` が届く | `WeakActorSystem::stop` で function ref を止めると、実行器が watcher に `Terminated` を届ける。ただし `PoisonPill` からこの経路に入る処理がない |

## 直し方

`crates/actor-testkit/bundle/src/test_kit/test_kit_base.rs` の `spawn_function_ref` だけを変える。ハンドラーは `PoisonPill` を `TestActor` に渡さず、自分の ref を `WeakActorSystem::stop` で止める。kernel の `function_ref` は変えない。原典の `FunctionRef` も `PoisonPill` を関数に渡すので、kernel の振る舞いは原典どおりである。

ハンドラーは自分の ref をパスで引き直して止める。ref そのものを持つと、ref、境界、ハンドラー、ref の循環になり、probe が解放されなくなる。

## 検証

`crates/actor-testkit/bundle/specs/interface/test_probe_poison_pill_contract.qnt` は原典だけから書いた最小の仕様である。`tests/test_probe_poison_pill_mbt_test.rs` がその run を本物の 2 つの probe で再生する。負の対照は、`PoisonPill` を受信キューに積んで probe を動かしたままにする変異（修正前の振る舞い）で、再生は最初の `PoisonPill` の段で退ける。

仕様の中では、修正前の振る舞いを `sendPoisonPillBugQueuesPill` として持つ。`step` には入れない。run `bugPillIsAMessageTest` はこれで `PoisonPill` を受信キューに積み、`pillNeverQueued` と `stoppedByTheFirstPill` が破れて `invariant` が成り立たないことを `quint test` で示す（#1190）。

## 残る差

- `PoisonPill` を受けた probe は、#1191 から次に系を駆動したときに止まる（[#1191 の設計](issue-1191-test-probe-poison-pill-from-another-thread.ja.md)）。別のスレッドで AutoPilot の実行が保留されている間は、それより前に届いたメッセージが受信キューに入るより先に、watcher に `Terminated` が届くことがまだある。原典では、前のメッセージを処理してから止まる。
- 原典の `TestActor` は `Kill` と `Identify` も自動受信で扱い、止まるときは `postStop` で受信キューの中身を dead letters に送る（`TestKit.scala:144-149`）。#1166 の範囲の外で、#1192 で戻した（`docs/design/issue-1192-test-actor-auto-receive.md`）。
