# ゴール G0issue303：PipeToSpec と RetrySpec

Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`) の `actor-tests/.../pattern/PipeToSpec.scala` 10件と `RetrySpec.scala` 12件を移す。すべて現行のアクター実行器と Rust の `Future` で検証できる。#234 の後の段を待つケースはない。

## 対象ノード

| id | Rust | 原典のケース数 |
| --- | --- | ---: |
| `actor-tests/src/test/scala/org/apache/pekko/pattern/PipeToSpec.scala` | `crates/actor/bundle/tests/pipe_to_spec.rs` | 10 |
| `actor-tests/src/test/scala/org/apache/pekko/pattern/RetrySpec.scala` | `crates/actor/bundle/tests/retry_spec.rs` | 12 |

## Rust の API

`fraktor_actor::kernel::pattern` に `pipe_to(future, &ActorRef, sender)` と `pipe_to_selection(future, &ActorSelection, sender)` を置く。`Future<Output = Result<T, E>>` を await すると、`Ok` の値または `Err` の原因を保持した `Status::failure` を送る。選択先は配信時に解決する。送り手を省く呼び方は `system.dead_letters()` を渡す。配信側に値を移し、呼び出し元には配信処理の完了を返す。既存の `AskFuture::pipe_to` を使うコードは同じ API で動く。

`retry(attempt, additional_attempts)` は失敗だけを待ち時間なしで再試行する。`retry_with(attempt, additional_attempts, should_retry, wait_before_retry)` は `&Result<T, E>` で成功と失敗を判定し、1から始まる再試行番号を `NonZeroUsize` で待機関数に渡す。待機関数は期限まで待つ `Future<Output = ()>` を返す。`ready(())` は Scala の `None` や長さ0の遅延に当たる。初回は最初の poll で始まり、追加回数を使い切るか判定が偽なら直近の結果を返す。試行を作る関数の `Err(E)` は、生成前に投げられる Scala の回復可能な例外に当たる。試行 Future の `Err(E)` と同じ経路を通る。

試行中の Future と待機中の Future は retry 自身が順に所有する。呼び出し元が retry を drop すると、その時点の Future も drop され、後続の試行は起きない。公開 API は呼び出し元が使う時計と実行器を受け入れる。ActorSystem のスケジューラにつなぐ形も検討した。ここで必要な順序は待機 Future の完了で表せるため、タイマー登録や実行器の起動を retry の責務に加えない。

## ケース対応

| 原典の組とケース | Rust のテスト | 観測する結果 |
| --- | --- | --- |
| PipeTo / work | `pipe_to_actor_sends_value` | 未完了の間は届かず、完了すると `42` が一度届く |
| PipeTo / signal failure | `pipe_to_actor_sends_failure` | `Status` に元のエラー型と `failed` が残る |
| PipeTo / pick up an implicit sender() | `pipe_to_actor_keeps_sender` | `42` と `testActor` が届く |
| PipeTo / work in Java form | `java_form_pipes_to_actor` | `42` が届く |
| PipeTo / work in Java form with sender() | `java_form_pipes_to_actor_with_sender` | `42` と `testActor` が届く |
| PipeToSelection / work | `pipe_to_selection_sends_value` | 待機中に作った子へ配信し、Probe に `42` が届く |
| PipeToSelection / signal failure | `pipe_to_selection_sends_failure` | 選択先の `Status` に元のエラー型と `failed` が残る |
| PipeToSelection / pick up an implicit sender() | `pipe_to_selection_keeps_sender` | 選択先へ `42` と `testActor` が届く |
| PipeToSelection / work in Java form | `java_form_pipes_to_selection` | 選択先へ `42` が届く |
| PipeToSelection / work in Java form with sender() | `java_form_pipes_to_selection_with_sender` | 選択先へ `42` と `testActor` が届く |
| Retry / run a successful Future immediately | `successful_future_runs_immediately` | 時計を進めずに `5` を返す |
| Retry / run a successful Future only once | `successful_future_runs_once` | `1` を返し、試行は1回 |
| Retry / eventually return a failure for a Future that will never succeed | `always_failing_future_returns_failure` | 6回目のエラー `Mexico` を返す |
| Retry / return a success for a Future that succeeds eventually | `eventual_success_is_returned` | 5回失敗した後に `5` を返す |
| Retry / return a failure when additional attempts are exhausted | `exhaustion_returns_last_failure` | 6回試行してエラー `6` を返す |
| Retry / exhaust additional attempts with delay function | `delay_function_receives_each_retry_number` | 待機番号は1から5。各期限に達すると次に進み、エラー `6` を返す |
| Retry / retry can be attempted without any delay | `no_delay_runs_all_attempts_on_first_poll` | 時計の進行なしで1000回試行し、エラー `1000` を返す |
| Retry / make one attempt when no additional attempts are configured | `zero_additional_attempts_still_run_once` | `1` を返し、試行は1回 |
| Retry / not make an additional attempt when none are configured | `zero_additional_attempts_return_first_failure` | エラー `1` を返し、試行は1回 |
| Retry / handle thrown exceptions in same way as failed Future | `factory_errors_are_retried` | Future を作る前の `Err` が5回続いた後に `5` を返す |
| Retry / be able to retry with predicate for value | `predicate_retries_successful_values` | 成功値1〜4を再試行し、`5` を返す |
| Retry / be able to skip retry with predicate for exception | `predicate_declines_a_given_error` | 初回の `IllegalArgument` を返し、試行は1回 |

## 実行環境で異なるところ

除外は0件。Java の `pipe(...).to(...)` と Scala の暗黙の送り手は、Rust の同じ関数呼び出しで配信と送り手を検証する。`RetrySpec` の `NonFatal` は回復可能なエラーを明示する `Result` に写す。`no delay` の原典は実時間100ミリ秒を上限とする。Rust では最初の poll が時計を進めずに完了することを調べ、ホストの負荷が検証結果を変えないようにする。

## Quint と Rust の照合

`crates/actor/kernel/specs/interface/retry_contract.qnt` は追加試行が0〜2回の `retry_with` をモデル化する。各待機は時計が2刻み進むと完了する。不変条件は、初回の即時開始、追加回数の上限、待機期限、1から始まる再試行番号を検査する。完了後と drop 後に遷移できないことはシナリオで確かめる。

Rust の `retry_mbt_test` はモデルの操作を実際の `retry_with` に再生し、試行の開始時刻、待機関数への引数、最終結果、drop による Future の解放を照合する。待機時間が変わる場合、遅延なしの連続試行、試行を作る関数が返す `Err` は `retry_spec.rs` で検証する。
