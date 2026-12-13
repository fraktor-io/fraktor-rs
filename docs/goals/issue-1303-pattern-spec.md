# ゴール G0issue1303：gracefulStop・after・timeout と PatternSpec

Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）の `actor/src/main/scala/org/apache/pekko/pattern/GracefulStopSupport.scala` と `FutureTimeoutSupport.scala` の `after`・`timeout` を足し、`actor-tests/.../pattern/PatternSpec.scala` の8件を移す。

## 対象ノード

| id | Rust | 原典のケース数 |
| --- | --- | ---: |
| `actor-tests/src/test/scala/org/apache/pekko/pattern/PatternSpec.scala` | `crates/fraktor-actor/tests/pattern_spec.rs` | 8（移植済み8件。ノードは #1478 まで red） |

## Rust の API

`fraktor_actor_kernel::kernel::pattern` に置く。

- `graceful_stop(&target, timeout)` と `graceful_stop_with(&target, timeout, stop_message)`（`blocking-api`）は `GracefulStopFuture` を返す。ask と同じ一時の参照が target を watch し、停止のメッセージ（既定は `PoisonPill`）を送る。target の `Terminated` で `true`、ほかのメッセージで `false`、期限までに止まらなければ `AskError::AskTimedOut`（原典の `AskTimeoutException`）。既に止まった target は watch に `Terminated` で答えるので、その `Terminated` を期限の前に受け取れば `true` になる。期限が 0 やごく短いと、止まった target でも先に期限切れと判定されて `AskError::AskTimedOut` になりうる（原典の `PromiseActorRef` も同じ）。
- 原典の `transform`（`GracefulStopSupport.scala:65-68`）は、結果が決まった時点で、`true` 以外なら `Unwatch` を送る。fraktor では ask の枠に結果が決まったときに走る処理（`AskHandle::on_settle`）を足し、そこで同じことをする。返事か失敗が届いたときはその場で、だれも結果を読まないまま期限が来たときは期限のタイマ（`AskTimer::LINKED`）が ask を期限切れにした時点で走る。結果が先に決まれば、そのタイマは取り消す。原典の `PromiseActorRef.apply`（`AskSupport.scala:728-744`）が結果の確定で予定した期限を cancel するのに当たる。
- 原典は停止のメッセージを `noSender` から送る。fraktor は `AskFuture::pipe_to` と同じく何もしない一時の参照から送る。宛先から系の `deadLetters` を引く口が無いためで、`docs/pekko-differences.md` に一時的な差として載せ、#1478 で戻す。PatternSpec の8件は送り手を観測しないので移植済みのケースに数えるが、差の一覧の決まり（ノードの green はノード単位）どおり、ノードは #1478 が閉じるまで green にしない。既に green だった PipeToSpec も、`AskFuture::pipe_to` に同じずれがあるので同じく green から下げる。#1478 を直す PR で両ノードを green に戻す。
- `after(duration, wait_for, value)` と `timeout(duration, wait_for, value)` は async fn。`retry_with`（docs/goals/issue-303-pattern-specs.md）と同じく、待ちは呼び出し元が `wait_for`（`Duration` を受けて、その時間が過ぎると完了する `Future<Output = ()>` を返す関数）で渡す。スケジューラや時計に縛らない。
- `after` は待ちが終わってから `value` を始める。`duration` が0なら待たずに始める（原典の `duration.length < 1`）。
- `timeout` は `value` をすぐ始め、最初の poll で完了していれば待ちを始めずに返す（原典の `future.value match { case Some(_) => future }`）。そうでなければ先に完了した方で決まり、期限が先なら `TimeoutException`（`Timeout of <ミリ秒> milliseconds expired`）。期限で終わると `value` を drop する（原典は `CompletableFuture` を cancel する）。`value` が先なら待ちを drop する（原典は予定した期限を cancel する）。出力は `Result<F::Output, TimeoutException>` で、`value` の失敗は `Ok` の中に残る。

## ケース対応

| 原典の組とケース | Rust のテスト | 観測する結果 |
| --- | --- | --- |
| gracefulStop / provide Future for stopping an actor | `graceful_stop_provides_a_future_for_stopping_an_actor` | 6 秒の待ちで `true` |
| gracefulStop / complete Future when actor already terminated | `graceful_stop_completes_when_actor_already_terminated` | 1 回目も、止まった後の 1 ms の2回目も、待ちの期限より前に完了する |
| gracefulStop / complete Future with AskTimeoutException when actor not terminated within timeout | `graceful_stop_fails_with_ask_timeout_when_actor_not_terminated_within_timeout` | 500 ms で `AskError::AskTimedOut` |
| after / be completed successfully eventually | `after_is_completed_successfully_eventually` | 1 秒進めると `Ok(5)` |
| after / be completed abnormally eventually | `after_is_completed_abnormally_eventually` | 1 秒進めると `Err(Mexico)` |
| timeout / be completed successfully eventually | `timeout_is_completed_successfully_eventually` | `Ok(Ok(5))` |
| timeout / be completed abnormally eventually | `timeout_is_completed_abnormally_eventually` | `Ok(Err(ABC))` |
| timeout / be completed with a TimeoutException if not completed within the specified time | `timeout_fails_with_timeout_exception_if_not_completed_within_the_specified_time` | 100 ms 進めると `Err(TimeoutException)` |

## 実行環境で異なるところ

除外は0件。

- 原典の `TargetActor` は `receive` の中で `Await.ready(testLatch, duration)` する。この系は1本のスレッドが運転するので、3件目の待ちは止まった `receive` をその場で動かす。ラッチは系を運転しない標準ライブラリのラッチにし、停止が期限切れになったら別のスレッドが開ける。原典の `intercept` の後の `latch.open()` と同じ順になり、ラッチの期限切れで target が失敗することはない。
- `after`・`timeout` の4件は、`retry_spec.rs` と同じ手で進める時計で、原典の時間だけ進める。`Future.firstCompletedOf(Seq(Promise[Int]().future, f))` は、完了しない future と `f` の先に完了した方を返す試験の中の関数にした。

## Unwatch の試験

`crates/fraktor-actor-kernel/src/kernel/pattern/graceful_stop_test.rs` が、system メッセージを記録する target と、決定を手で走らせて取り消しを数える期限のタイマで確かめる。

- 期限切れ：結果を読まなくても、期限の後に `Watch` に続いて同じ一時の参照の `Unwatch` が届く
- target の `Terminated` が先：`Unwatch` は届かず、期限のタイマはその場で取り消され、結果は `true`。実時間を待たない
- ほかのメッセージが先：その場で `Unwatch` が届き、期限のタイマは取り消され、結果は `false`

負の対照：`Unwatch` を送らない版では1件目と3件目が落ち、結果の確定で期限のタイマを取り消さない版では2件目と3件目が落ちる。

## Quint と MBT

この PR には入れない。オーナーの決定（2026-12-06「Spec写した後でいいから考慮して」）に従い の報告で、状態と順序に関わるケースの一覧として `.qnt` と MBT の不足を挙げる。gracefulStop の watch・停止・`Terminated`・期限・`Unwatch` の順と、`timeout` の競争が対象になる。
