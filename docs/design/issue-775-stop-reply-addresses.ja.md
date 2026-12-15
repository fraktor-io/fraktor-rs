# #775 ask と ScatterGather の返信アドレスを止める

[English](./issue-775-stop-reply-addresses.md) | 日本語

アクターが受け取った問い合わせの返信先を `ActorSystem::stop` または `ActorContext::stop` に渡すと、未完了の問い合わせは `ActorKilledException("Stopped")` で完了する。返信先を監視していたアクターは、同じ返信先を指す `Terminated` を1回受け取る。

## Pekko v2.0.0 との対応

原典はコミット `9fbd2283b1cf701c90a1223bf621942c191db61f`。

| Pekko | fraktor |
| --- | --- |
| `ActorSystemImpl.stop` は guardian の直下の子を `StopChild` で止め、それ以外には `InternalActorRef.stop()` を呼ぶ。[ActorSystem.scala L970–979](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L970-L979) | `ActorSystem::stop` は `SharedTables::stop_from_system` を通る。返信アドレスの親は `/temp` なので `SharedTables::stop` に進む。 |
| `ActorCell.stop` は自身の子を `shallDie` に記録し、対象に `InternalActorRef.stop()` を呼ぶ。[Children.scala L132–145](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L132-L145) | `ActorContext::stop` は `SharedTables::stop_from_context` を通る。親の表を更新した後、`SharedTables::stop` に進む。 |
| `PromiseActorRef.stop` は約束の完了を試み、監視登録を取り出して `DeathWatchNotification` を送る。完了に使う失敗は `ActorKilledException("Stopped")`。[AskSupport.scala L654–678](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala#L654-L678)・[L711](https://github.com/apache/pekko/blob/9fbd2283b1cf701c90a1223bf621942c191db61f/actor/src/main/scala/org/apache/pekko/pattern/AskSupport.scala#L711) | 通常の ask は `AskError::Failed` に原因を保持し、`pipe_to` には `Status::failure` を送る。ScatterGather は #772 の `PendingReply::stop` で `Status::failure` を送り、返信アドレスの期限を取り消す。どちらの通知も `existence_confirmed = true`、`address_terminated = false` になる。 |

## 停止の経路

`ActorRef::for_temporary_reply` で返信アドレスを作り、システムメッセージの配送先と `ActorRefKind::TemporaryReply` を登録する。`SharedTables::stop` はこの種類の参照に `Terminate` を直接送る。返信アドレスを持つ側の系からも、別の系の routee からも、参照自身が処理を引き受ける。`stop` の公開シグネチャは既存のものを使う。

通常の ask では、返信と `Terminate` が同じ完了処理を使う。返信スロットのロック内で期限と既存の結果を確認し、最初の結果を記録する。通知先と `pipe_to` の配送先を取り出し、ロックを解放してからメッセージを届ける。期限切れや返信で完了済みの結果はそのまま読み取れる。ScatterGather では `Terminate` が #772 の `ScatterGatherReply::close` に届く。

## 検証

`ask_reply.qnt` は、ask の結果、`pipe_to` の配送数、監視登録と通知数を、各操作の配送を終えた時点で照合する。`scatter_gather_reply.qnt` では両方の公開 API に対応する停止操作を足し、失敗の配送と監視通知に加えて期限の取り消しを照合する。どちらも、停止を繰り返した場合や遅い返信を届けた場合に結果と通知数が増えないことを確かめる。

Rust の統合テストは、通常の ask と ScatterGather それぞれについて、両方の公開 API から停止する。Rust の MBT は同じ公開 API で Quint のトレースを再生する。ScatterGather の `ActorContext::stop` は、別の系にいる routee からも再生する。
