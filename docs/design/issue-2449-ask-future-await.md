# #2449 `AskFuture` を async のコードから `.await` できるようにする

## 目的

`ActorRef::ask` が返す `AskFuture` と `ask_with_status` が返す `StatusAskFuture` は、これまでスレッドを止めて待つ口（`await_result`・`try_await_result`）と `pipe_to` しか持たず、`core::future::Future` を実装していなかった。そのため tokio の利用者は、`async fn` の中で `tokio::task::spawn_blocking` にブロッキングの待ちを包んでいた（`examples/examples/adaptor_tokio_hello.rs`）。Pekko v2.0.0 の `ask` は `Future` を返し、待たずにつなげられる。

この変更で、両者に `Future` を実装し、`.await` で結果を受け取れるようにする。既存の 4 つの口（`is_completed`・`await_result`・`try_await_result`・`pipe_to`）の振る舞いと、`ask` の期限・失敗の型は変えない。`.await` を使わない利用者から見て変わる点は無い。

## 原典の Spec で `pipeTo` 以外のつなぎ方が要るケース

Pekko v2.0.0 の `actor-tests`・`actor-typed-tests`・`testkit`・`actor-testkit-typed` の `src/test` のうち、`ask` を使うファイル（` ? `・`.ask(`・`ask(`・`.ask[`・`askWithStatus` を含む 57 ファイル）で、`map`・`flatMap`・`onComplete`・`foreach`・`recover`・`recoverWith`・`andThen`・`transform`・`transformWith`・`failed`・`zip`・`zipWith`・`fallbackTo`・`filter`・`collect`・`Future.sequence`・`Future.traverse`・`Future.firstCompletedOf` を含む行を `git -C pekko grep`／`git show v2.0.0:<path>` で抜き出した（135 行）。そのうえで、コレクションへの呼び出しを除き、`ask` の `Future` に当てている行を 1 件ずつ読んで分けた。

| 箇所（v2.0.0） | つなぎ方 | 後の扱い | 移植で要るもの |
|---|---|---|---|
| `actor-tests/.../pattern/AskSpec.scala:132-135` | `mapTo[ActorIdentity].map(_.ref.get)` | `Await.result` で待つ | 待ってから値を取り出せば同じ |
| `actor-tests/.../actor/ActorSystemSpec.scala:294-295` | 3 つの `ask` に `Future.sequence` | `Await.result` で待つ | 3 つを順に待てば同じ |
| `actor-tests/.../pattern/StatusReplySpec.scala:166`・`:174` | `askWithStatus` の `failed` | `futureValue` で待つ | 待って失敗を取り出せば同じ |
| `actor-typed-tests/.../typed/AskSpec.scala:83`・`:117`・`:134`・`:189`・`:225`・`:290`・`:298`、`ActorRefIgnoreSpec.scala:100` | typed の `ask` の `failed` | `futureValue` で待つ | typed の ask（この issue の外）。待って失敗を取り出せば同じ |
| `actor-typed-tests/.../docs/.../InteractionPatternsSpec.scala:505`・`:516`・`:521`・`:570`・`:581`・`:585`（`scala-3` の同じ文書にも同数） | typed の `ask`・`askWithStatus` の `onComplete`（表示だけ）と `flatMap`（返事を失敗に変える） | 直後の `futureValue` で値を確かめる | typed の ask（この issue の外）。待ってから変換すれば同じ |
| `actor-tests/.../actor/ActorLifeCycleSpec.scala:214-216` | `flatMap`・`recover`・`pipeTo` | — | `ask` ではなく `Future { ... }` に当てている。対象外 |
| `actor-tests/.../actor/ActorSelectionSpec.scala:81` | `resolveOne` の `recover` | — | `ask` ではない。対象外 |
| 各所の `mapTo[T]`・`futureValue` | 型の絞り込み・待ち | — | `Message::downcast_ref` と待つ口（または `.await`）で足りる |

classic の `ask`（`AskFuture`・`StatusAskFuture`）に、待つことと `pipeTo` で表せないつなぎ方が要るケースは 0 件だった。`map`・`Future.sequence`・`failed` はどれも直後に待っており、待ってから値を変換すれば同じ結果になる。typed の文書の `onComplete` は結果を表示するだけで、確かめは `futureValue` が行う。そのため、この変更では `map`・`onComplete` などの口を足さない。Rust では `.await` で受け取った値に普通の式をつなげば、`map` や `flatMap` と同じことが書ける。

## 設計

### 公開の口

- `impl Future for AskFuture`（`Output = Result<Message, AskError>`）。結果は ask そのものの結果で、返事、`AskError::Failed`、期限切れの `AskError::AskTimedOut` のどれか。待ちの上限を持たないので `AskError::WaitTimedOut` は返さない。
- `impl Future for StatusAskFuture`（`Output = Result<Message, StatusAskError>`）。`try_await_result` と同じく、`StatusReply` の成功の値か失敗に分ける。
- `IntoFuture` は使わない。`AskFuture` を値で poll するので、1 つの ask を `.await` する task は 1 つに限られる。`&AskFuture` に `.await` を許すと、同じ ask に task が複数つき、登録を外すときに他の task の分を外しうる。
- `ask`（期限なし）の `.await` は返事まで決まらない。上限が要るときは実行環境のタイマ（`tokio::time::timeout` など）で包む。

### Waker の持ち方（`no_std`）

ask の結果は、kernel の ask の取り決め（`ask_protocol.rs`）の `AskState` が `LockCell` の中に持つ。Waker もここに持つ。外部の実行器や std には頼らない。使うのは `core::task` だけ。

`.await` する task の Waker は、ドメイン層の値オブジェクト `AskAwaiter<W>`（`crates/fraktor-actor-kernel-domain/src/pattern/ask_awaiter.rs`）で持つ。状態は 3 つで、遷移ごとに手放す Waker を呼び手に返す。

| 状態 | 意味 |
|---|---|
| `Idle` | 待つ task が無い（まだ poll していない、または future を捨てた） |
| `Waiting(w)` | ask が未決のときに poll した最後の task の Waker |
| `Settled` | ask が決まった。poll は結果を読み、Waker を持たない |

| 遷移 | `Idle` | `Waiting(v)` | `Settled` |
|---|---|---|---|
| `poll(w)` | `Waiting(w)`、`Pending(None)` | `Waiting(w)`、`Pending(Some(v))` | `Settled`、`Ready(w)` |
| `settle()` | `Settled`、`None` | `Settled`、`Some(v)`（起こす） | `Settled`、`None` |
| `release()` | `Idle`、`None` | `Idle`、`Some(v)` | `Settled`、`None` |

- 登録は高々 1 つで、型がそれを表す。
- 次の poll は、前の Waker を `will_wake` で比べずに差し替える。Waker の複製はロックの外で先に作るので比べても複製は省けず、比べるには比較の trait を値オブジェクトに持ち込む必要があり、どちらの Waker も同じ task を起こす。差し替えた古い Waker は返して、ロックの外で捨てる。
- `settle` は `AskSink::deliver` が結果を記録するのと同じロックの中で呼ぶ。返った Waker は、ほかの待ちの Waker と一緒に、ロックを放した後で `wake` する（既存の `wake_all`）。
- `release` は `AskFuture` の `Drop` で呼ぶ。ask と期限は止めない。Pekko でも `Future` の参照を捨てても ask は続き、期限のタイマは `PromiseActorRef` を期限まで持つ。

### 完了の通知と Waker の登録の競合

`AskHandle::poll_result` は次の順で動く。

1. `expire_if_due` で、期限を過ぎていれば ask を期限切れで決める（既存の `is_completed` と同じ「見たら決める」）。
2. Waker をロックの外で複製する。
3. ロックの中で `AskAwaiter::poll` を呼ぶ。`Settled` なら `final_result` を返し、未決なら Waker を持つ。
4. ロックの外で、手放した Waker を捨てる。
5. 未決なら `arm_deadline` で期限を張る（`pipe_to`・`on_settle` と同じ）。ほかに誰も ask を見ていなくても、期限のタイマが ask を決めて task を起こす。

結果の記録（`deliver`）と Waker の登録（3）は同じロックの中にあるので、「未決と読んだあとに結果が入り、登録した Waker が起こされない」（lost wakeup）は起きない。登録が先なら `deliver` が取り出して起こし、結果が先なら poll が `Ready` を返す。

### Rust 固有の異常遷移 3 観点

| 観点 | 扱い | 確かめる場所 |
|---|---|---|
| in-flight／deferred callback（結果の記録から `wake` までの間、期限が過ぎてからタイマが判定を走らせるまでの間） | `wake` は結果を記録してロックを放した後に呼ぶ。その間の poll は `Ready` を返す。時計が期限を過ぎてタイマが判定を走らせる前に poll か返事が来ると、それが ask を期限切れで決めて判定を止める。poll が決めたときは、その poll の中から自分の task の Waker を起こす | `ask_await.qnt` の `wakeSeesResult`・`PassDeadline` と `FireTimer` の分割・`lookBeforeTimerTest`・`replyBeforeTimerTest`。再生では、`wake` の中から future を poll し直し、まだ pending だった回数（`earlyWakes`）を照合する。task 自身の poll の中の wake は future を持てないので数えるだけにする |
| 未実行の `Drop`（task の破棄・実行環境の停止） | `AskFuture::drop` が Waker を放す。ask と期限は続く | `dropWhileWaitingTest`・`dropThenExpiryTest`、変異 `drop-keeps-waker` |
| コールバックの再入 | `wake` の中から同じ future を poll し直しても、ロックを持っていないので止まらず `Ready` を返す。Waker の複製・捨てる・起こすはどれもロックの外で行う | 再生の `Probe::wake_by_ref`（`try_lock` で future を取り、poll する）。`ask_awaiter_lock_test.rs` は、複製・捨てる・起こすのたびに ask のロックを見る Waker で、差し替え・future の破棄・返事・決着後の poll の経路を通し、ロックの中で呼ばれた回数が 0 であることを確かめる（差し替えた Waker をロックの中で捨てる版では 2 回になって落ちる） |

`mem::forget` で `Drop` を飛ばした future の Waker は、ask が決まるまで残り、決まったときに 1 回起こされて捨てられる。期限の無い ask を返事なしで forget した場合だけ、Waker が残り続ける。

### 実行環境を駆動しない

`try_await_result` は、待つ文脈が ask 先の system の wait driver に付いていれば、その system を駆動しながら待つ。`.await` は駆動しない。呼び手のブロッキングの待ちの中でしか動かない system（`attach_wait_driver` だけで動かす `ChannelBoundary` の system や、手で回す実行器）の ask を `.await` するときは、別のものがその system を動かす必要がある。tokio の `spawn_system` と、スレッドのプールで actor を動かす std の system では、何もしなくても返事が届く。

## 検証

### Quint（`crates/fraktor-actor/specs/ask_await.qnt`）

Pekko に対応物が無い poll・Waker・`Drop` の経路は、Rust の実装の経路を確かめて模型にした。原典にあるのは結果が 1 回だけ決まること、返事・失敗・期限の競り合い、system の終了で期限が捨てられることで、`.qnt` の冒頭に原典の行を書いた。

状態と action と本番コードの対応：

| `.qnt` | 本番コード |
|---|---|
| `awaiter`・`pollAwaiter`・`settleAwaiter`・`releaseAwaiter` | `AskAwaiter`・`poll`・`settle`・`release`（`ask_awaiter.rs`） |
| `PollFirst`・`PollSecond` | `<AskFuture as Future>::poll` → `AskHandle::poll_result`（`ask_protocol.rs`） |
| `Reply`・`Fail` | 一時の返信先への返事 → `AskSink::deliver` |
| `PassDeadline` | 時計が期限を過ぎる（判定はまだ走らない） |
| `FireTimer` | 期限のタイマの判定 → `expire_if_due` → `deliver`（決着で止めた判定は走らない） |
| `Terminate` | `end_deadline_with_system`（`AskDeadlineWithSystem`） |
| `DropFuture` | `<AskFuture as Drop>::drop` → `AskHandle::release_awaiter` |
| `s.armed` | 張った期限の判定（`ArmedDeadline`） |
| `s.first`・`s.second` の `registered` | `AskState::awaiter` が持つ Waker |

Lean で証明した性質と `.qnt` の不変条件の対応：

| 証明した性質 | Lean の定理 | `.qnt` |
|---|---|---|
| 登録は高々 1 つ | `pending_poll_keeps_latest` | `oneWaker` |
| 差し替えた古い Waker と、`Drop` で手放す Waker を必ず返す | `pending_poll_keeps_latest`・`release_hands_back_kept` | `oneWaker`（再生では、返さずに残った Waker の参照数で落ちる） |
| 決着後と `Drop` 後は登録 0 | `nothing_kept_after_settle`・`nothing_kept_after_release`・`ready_keeps_nothing` | `nothingKept` |
| 決着で起こすのは持っていた Waker | `settle_wakes_kept` | `noLostWakeup` |
| 3 つの遷移は Rust の関数と一致する | `poll_refines`・`settle_refines`・`release_refines` | `pollAwaiter`・`settleAwaiter`・`releaseAwaiter` |

不変条件は `oneWaker`・`nothingKept`・`settlesOnce`・`wakeSeesResult`・`noLostWakeup`・`readyIsResult`・`awaitedExpires`。各 action は正の run のどれかで 1 回以上起きる。`quint test` は正の run 14・負の対照の run 6 が通る。6 つの `bugStep*` は `quint run` で `[violation]` になる。

検査の規模：`quint-verify/ask_await.json` は既定の段数 5、Full の段数 6 で登録した。手元の Mac の Apalache で、段数 5 は 25 秒、段数 6 は 38 秒だった（段数 8 は Spark で 154 秒かかり、Full の打ち切り 120 秒を超えるので登録しない）。最も長い正の run は 6 段なので、Full は run の長さまでのすべての並びを見る。WakerName は 2 つ、ask は 1 つに絞っており、ask を複数持つ組み合わせと 7 段以上の並びは見ない。

### MBT（`ask_await_mbt_test.rs`）

kernel の source tree に置き、手で進める ask の時計とタイマ（`MANUAL_ASK_TIMER`）で 14 の run を再生する。ask が持つ Waker の数は Waker の参照数から、期限の数は手で進めるタイマの `armed_decisions` から読む。ask そのものは poll 以外で見ない（見ると期限切れが見る側で決まり、poll が期限を張ったかが分からなくなる）。

負の対照は、模型を 1 か所ずつ書き換えた 9 つの変異を本物に再生させ、変えた段と欄で退けられることを確かめる（`settle-keeps-waker`・`poll-keeps-old-waker`・`drop-keeps-waker`・`poll-leaves-deadline`・`wake-before-result`・`look-wakes-nobody`・`late-reply-replies`・`look-does-not-expire`・`termination-keeps-deadline`）。実装を壊した版（`poll_result` の期限を張る処理を外した版、`Drop` の Waker を放す処理を外した版）で、正の再生が落ちることも手元で確かめた。

### Lean 4

`AskAwaiter` の 3 つの遷移を `ask_await.qnt` の `pollAwaiter`・`settleAwaiter`・`releaseAwaiter` から訳し、Aeneas が抜き出した Rust の関数と一致すること、登録が高々 1 つであること、決まった後と `Drop` の後は登録が 0 であること、遷移が Waker を失わず増やさないことを証明する（`tools/lean/AskAwaiter/`）。ロックの中の扱い（`AskState` から遷移を呼ぶだけ）とタイマの駆動は、Quint と MBT で受け持つ。

### 実行環境での試験

`crates/fraktor-actor/tests/ask_await_test.rs` で、スレッドのプールで actor を動かす std の system に、試験のスレッドで poll する小さな実行器から `.await` する試験と、tokio の `spawn_system` の上で `.await` する試験を置いた。返事、期限切れ、期限の無い ask を `tokio::time::timeout` で捨てる場合を確かめる。待ちは `FRAKTOR_TEST_TIME_FACTOR` で伸ばす。
