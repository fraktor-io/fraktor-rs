# 配送を抜けた panic から終了を始める（#737）

[English](./issue-737-fatal-delivery.md) | 日本語

Pekko v2.0.0 の ActorSystem は、専用のスレッドファクトリに uncaught handler を渡す。致命的な例外がそのハンドラまで届くと、設定が on なら `System.exit(-1)`、off なら `terminate()` をその場で呼ぶ。`terminate()` は終了を始め、完了を表す `whenTerminated` を返す。既定値は on。[ActorSystem.scala:875–927](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L875-L927) · [ActorSystem.scala:1120–1135](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L1120-L1135) · [reference.conf:88–90](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/resources/reference.conf#L88-L90)

| 配送の場所 | Pekko の uncaught handler | #738 時点の fraktor |
|---|---|---|
| 同じ系の実行許可を使い回す | ハンドラまで届いた致命的な例外を on ならプロセス終了、off なら系の終了にする。 | 内側の `Executor::lend` は巻き戻しを捕まえない。`run_task` は外側の run が残っているため `fatal_delivery` を立てず、外側の actor catcher が panic を捕まえることもある。 |
| 系 A の受信から系 B を駆動する | ハンドラを登録した系の設定を使い、プロセスまたはその系の終了を始める。 | B の許可を返しても A の許可が残る。`holds_no_permit` が false になるため B の設定が適用されない。 |
| 系の終了処理中 | 終了中でもハンドラは on のプロセス終了を試み、off では `terminate()` を呼ぶ。 | `terminate_system` の実行中、終了予約がある間、`/system` が終了フックを待つ間は `mark_fatal_delivery` が印を立てない。 |
| `no_std` | JVM は uncaught handler を通じて on と off の処理を呼べる。 | #759 で実行文脈を見分けられるようになった。`settle_unwind` に panic を捕まえる実装がなく、フックもその場での終了も始まらない。巻き戻せる環境では、次の駆動が `fatal` を見て系を閉じる。 |

Pekko の発火点はスレッドの uncaught handler で、同じスレッドが複数の系の実行許可を握るという状態は fraktor の駆動方式に固有である。fraktor は #738 の `FailureCatcher` を抜けた配送 panic を、配送した系の致命的な失敗として扱う。外側の actor catcher が同じ値を捕まえる前に、その系の設定を適用する。

## 駆動した系で発火させる

`run_task` の巻き戻し時に、その系の `ExecutorState` が配送の失敗を記録する。`lend` と `try_lend` は、許可を取った場合も使い回す場合も、駆動が巻き戻ったところで印を引き取る。失敗した `MailboxRun` のセルと予約はその時点で返っている。状態表の短いロックを解放してから境界フックを呼ぶ。`FatalErrorSettings` と `ShardBoundary` のシグネチャはそのまま使う。

on のフックが戻る場合と off の場合は、同じ終了要求を残す。要求を立てる処理は一度だけ実行し、同じ系の外側へ同じ panic が伝わってもフックを繰り返さない。再入中は外側の `receive` がセルを借りているため、終了処理はそのセルを返してから進める。別の系の許可は対象の系の終了を妨げない。系の終了 callback は対象の実行許可を返してから走り、呼び手には元の panic を返す。

終了予約や `/system` のフック待ちからは `terminate_system` を進める。同期終了の駆動そのものから panic が抜けたときは、停止処理の途中にいた actor がある。`post_stop` を二重に呼ばないよう、残りの経路を閉じ、登録済みの系の終了 callback と `when_terminated` を完了させる。フック待ちで応答がまだ無い場合は、通常の終了と同じく完了まで待つ。

最外の許可がすべて戻ったときにフックを呼ぶ形では、同じ系の外側にいる catcher に先を越される。許可を返して取り直す形では、別の駆動が途中の状態を引き取れる。系ごとの許可を保ったまま処理し、外部の終了 callback は短い状態表ロックと実行許可の両方から出たあとで呼ぶ。

## no_std に残る差

`catch_unwind` が捕まえるのは std の巻き戻しである。`panic = "abort"` では巻き戻しによる `Drop` が走らない。巻き戻せる環境でも、`Drop` の中で境界フックや別の actor の終了処理が panic すると二重 panic になる。#759 の `reentry_context_id` は実行許可の再入を見分けるためのものである。no_std バイナリ全体の `#[panic_handler]` はアプリ側が決める。安定版 Rust の `no_std` 環境で、アプリや実行基盤が panic を捕まえる手段を提供しない場合、配送 panic が漏れた時点での境界フックの呼び出しや系の終了開始は保証できない。#737 では、この構成に残る差を「環境の違い」として扱う。[Pekko との差の記録](../pekko-differences/737-no-std-fatal-panic.yaml) · [Rust の `catch_unwind`](https://doc.rust-lang.org/std/panic/fn.catch_unwind.html) · [Rust Reference の panic](https://doc.rust-lang.org/reference/panic.html#unwinding)

## モデルと再生

`fatal_delivery_contexts.qnt` は、panic を受け取った時点で境界が呼ばれた回数、終了 callback の回数、終了の完了を記録する。入れ子の駆動は内側で panic を受け取った時点も観測する。終了フック待ちの場面では、失敗する配送の後ろにフックの完了通知を生むメッセージを置く。フックが戻るテスト用の境界を使い、on と off の終了をどちらも比較する。

Quint 0.35.0 の `quint run` を seed `0x737` で実行した。std の5場面を on/off で試し、修正後の `step` は10件とも `immediate` を満たし、従来の `oldStep` は10件とも違反した。no_std の on/off も `immediate` に違反した。no_std の観測は panic が巻き戻る構成を表す。`quint test` は12件が通った。以下で std のトレースを再生成し、差分を確認できる。

```sh
python3 scripts/fatal_delivery_traces.py --check
```

Rust の `fatal_delivery_replay_test` は公開の駆動 API で両方のトレースを再生し、従来の観測と異なり、修正後の観測と一致することを調べる。Rust ビルドの停止中に作業したため、ローカルでは Rust の RED と GREEN の実行を行っていない。
