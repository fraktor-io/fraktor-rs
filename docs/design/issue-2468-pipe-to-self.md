# typed の `ActorContext::pipe_to_self`（#2468）

## 原典との対応

| 原典 v2.0.0 | fraktor |
|---|---|
| `scaladsl/ActorContext.scala:331-338` `pipeToSelf(future)(mapResult: Try[Value] => T)`、`javadsl/ActorContext.scala:343` | `dyn ActorContext<T>::pipe_to_self(future: impl Future<Output = Result<V, E>>, map_result: impl FnOnce(Result<V, E>) -> T)`。`Try` と Java の `(value, throwable)` は `Result` で受ける（`docs/design/null-option-audit.md` の「Either・Try・Future の写し」） |
| `ActorContextImpl.scala:280-294` `future.onComplete(value => self ! AdaptMessage(value, mapResult))(parasitic)` | `PipeToSelfRequest::pipe` が future を `PipePoller` で回し、Ready を観測したら `AdaptMessage::new(adapt)` を自分へ送る（送り手は dead letters、原典の noSender） |
| `ExecutionContext.parasitic`（完了したスレッドでコールバックを動かす。コールバックは `AdaptMessage` を送るだけで future に戻らない） | `PipePoller`：`pipe_to_self` を呼んだところで1回 poll する。以後の wake は poll せず、系ごとの poll 役（`/system/pipe-to-self`）へ1回分の poll を渡す |
| `ActorAdapter.scala:108-114`・`:202-222` `withSafelyAdapted` | 既存の `ActorAdapter::with_safely_adapted`。変換の関数の panic は `MessageAdaptionFailure` になり、扱わない behavior は監督へ失敗を渡す（`BehaviorImpl.scala:73-76`） |
| `BehaviorTestKitImpl.scala:232` の `AdaptMessage` | `StubbedActorContext` は、`pipe_to_self` の中で Ready なら結果を関数を動かさずに `AdaptPiped` として自分の inbox へ入れる。以後の wake は `PipedRunEnvelope` を inbox の末尾へ入れ（inbox のキューは弱い参照で持つので、未処理の封筒を残したまま kit を捨てても future は残らない。オーナーの再審査 ②）、`BehaviorTestKit::run_one` が最も古い封筒1件について poll を高々1回し、Ready なら同じ回で既存の変換失敗の処理を通して behavior に渡す。Pending なら通常のメッセージを消費せずに終える。関数は完了した側では動かず、その失敗は完了した側へ漏れない。`TestInbox::receive_message` でこれらの封筒を取り出すと `run_one` を使うよう案内して落ちる（`behavior_test_kit_pipe_to_self_test.rs`） |

## 呼べる場所と完了する場所

原典の `pipeToSelf` はほかのスレッドからも呼べる（`ActorContext.scala:334-335`）。fraktor の `ActorContext` は、actor が受信・信号・`setup` を処理する間だけ behavior に貸す参照なので、`pipe_to_self` はその間にしか呼べない。この差は #2468 に固有の Rust の借用による環境の違いとして記録した（`docs/pekko-differences/2468-pipe-to-self-call-site.yaml`、オーナー裁定 ②）。future の完了は、どのスレッドで起きてもよい。

## Rust 固有の経路：future の poller

Rust の future は poll されないと進まず、poll はその future の中へ戻る。原典のコールバックは `AdaptMessage` を送るだけなので、wake したスタックで poll すると原典に無い再入になり、生成側が自分のロックを持ったまま wake するとデッドロックし、自分で wake し続ける future は actor を占有する（CodeRabbit の指摘、オーナー裁定 ① ①）。そこで poller の状態遷移を `fraktor-actor-typed-domain` の `PipePollState`（`on_wake`・`on_poll_start`・`on_poll_end`）に切り出し、Lean 4 で証明した（`tools/lean/PipePoll`。Charon・Aeneas の抽出は `tools/lean/PipePoll/Generated.lean`）。typed の crate が kernel-domain から使えるのは `actor` の値オブジェクトだけなので（`tools/actor-architecture/tests/dependency_directions`）、typed-domain に置いた。

- 状態は `Idle`・`Scheduled`・`Polling`・`Notified`・`Done`。最初の poll は `pipe_to_self` の中で高々1回。
- wake は poll しない。`Idle` の poller だけが1回分の poll（`PipedRun`）を後の番へ渡し（`Scheduled`）、渡した分が残る間の wake は何もしない（通知をまとめる）。poll 中の wake は `Notified` の印だけを残す。
- 渡された1回分は poll を高々1回する。Pending で `Notified` なら、同じ回でもう一度 poll せず、次の1回分を後の番へ渡す。自分で wake し続ける future の間にも、ほかのメッセージは進む。
- 実際の系の後の番は、系ごとに1つの poll 役（`/system/pipe-to-self` の classic actor）の mailbox。poll 役は系の拡張 `PipeToSelfPoller` が `system_actor_of` で作り、その拡張が作った参照だけを共有する。名前を先に別の actor が取っていたときは、poll 役は名前に番号を付けた空きの名前（`pipe-to-self-1` など）で始まり、先に住む actor へは何も渡さない（オーナーの再審査 ①）。actor を作れない系（止まりかけた系）や拡張を引けないときは poll 役を持たず、future は pipe したところで1回 poll し、pending ならその場で（pipe した actor のスタックで）解放する。future は、最初の poll の前に系の poll 役の拡張に登録する（`PipeToSelfRequest::pipe` の `keep`）。kernel は actor を止めるとき、mailbox を止め、`post_stop` を走らせてから残りを dead letters へ送り、cell を外す。そのため、登録した future は、poll 役への tell が断られる前に必ず解放済みになり、断られた1回分の `Drop` は何も解放しない（別系統の下見の指摘 1・2）。登録されなかった future（poll 役が無いか、止まった後）では、別のスレッドの wake が渡した1回分を poll 役へ渡さず、落とさずに置き場へ預け、pipe した actor が future を解放した後に落とすので、wake したスタックでは何も解放しない（Cursor 4901827383）。渡しの印は、schedule が panic しても外れるガード（`HandOverMark`）で付け、poll が panic したときは、ガード（`PollInProgress`）が poller を止める（指摘 4）。拡張を別の呼び手が作っている最中の要求（`ExtensionInProgress`、待ちの信号を持たない host での同時の初回利用で起きる）は、上限つきで繰り返し、上限を超えると poll 役なしとして pending の future を解放する。その future の結果は失われ、Pekko は失わない（#2676 で直す。一時的なずれ `docs/pekko-differences/2676-pipe-to-self-poller-creation.yaml`）。待ちの信号を持つ host でも、作成が classic の期限を越えると同じになる。この拡張の取得は weak の経路で、作成の panic は失敗として残る（`extension_reservation.rs:40-45`）ので、作成中は残らない（#2677 は classic の登録の件で、この拡張には当たらない）。poll 役の mailbox は、系の既定の mailbox が上限つきでも、上限なし（`pekko.actor.mailbox.unbounded-queue-based`）を明示する。満杯の mailbox に断られた1回分が落ちると、動いている系で future が解放され、結果を失うため（オーナーの再審査）。tick へ遅らせた1回分は、tick で poll 役へ渡し直し、poll は receive の中（kernel の失敗の境界の中）で行う。登録されなかった future の置き場（`ParkedRun`）は、解放のときに同じロックで閉じ、閉じた後に渡された1回分はロックの外で落とす。以前の版はこのとき scheduler の tick へ渡していたが、止まった scheduler が断ると、渡した1回分の `Drop` が wake したスタックで future を落としうるので（オーナーの再審査）、tick への渡しをやめた。tell は宛先を同じ呼び出しの中で動かさないので、手動の系では `run_until_idle` と待つ側の駆動、スレッドのある系では dispatcher が後で動かす。利用者が dispatcher に、呼び出し元のスタックで task を動かす execution context を設定した系では、poll 役への配送が渡しの最中に同じスタックで起きうる。poll 役は渡しの最中（`PipePoller::is_handing_over`）なら poll せず、scheduler の次の tick へ遅らせる。
- Ready を観測した番で `AdaptMessage` を対象の actor へ送り、変換は対象の actor の中で行う。対象が止まった後の Ready は dead letters へ行き、変換は動かない。
- 系が止まるとき、poll 役は `post_stop`（終了中の自分のスレッド）で、拡張 `PipeToSelfPoller` が `Weak` で持つ全 poller を止め、pending の future と変換の関数を解放する（`PipePollState::on_system_stop`：`Done` 以外を `Done` にし、poll 中でなければ今解放し、poll 中ならその番が poll の終わりに解放する。その番が解放するかどうかは `PipePollState::on_pending_poll_end` が poll の終わりの状態から `PipePollEnd`（`Again`・`Wait`・`Release`）として決め、状態の更新と同じロックの下で使うので、後の番の future を前の番が解放しない。CodeRabbit 4901743018・4901862804。Lean で `on_pending_poll_end_refines` と `a_run_releases_only_when_stopped_during_its_poll` を証明し、Quint の pure の性質 `aRunReleasesOnlyWhenStoppedDuringItsPoll` にした）。解放は1件ずつ panic を捕まえ、全部を解放してから最初の panic を上げる。上げない payload は、落とすときの panic も捕まえて解放を止めず、すでに巻き戻っている最中なら落とさずに忘れる（CodeRabbit 4901743016・4901862807・4901862812）。その後の wake は `Done` を見て何も渡さず、wake したスタックでは何も解放しない（Cursor の指摘 4901290534 と CodeRabbit の Architecture の指摘。オーナーの決め：案 A）。poll 役が止まった後に pipe した future は、pipe した actor のスタックでその場で解放する。poll 役の再起動では解放しない（`pre_restart` は何もしない）。BehaviorTestKit は、kit の文脈が落ちるときに同じく解放する。
- 残ること：生成側が pending の future の最後の waker を起こさずに落とすと、値の最後の参照を落としたときと同じく、生成側のスタックで future が落ちる（Rust の `Waker` の意味のまま）。
- pending の future は、渡す前に置き場へ戻す。結果が出た future は poller が落とし、poller と future が持つ waker の循環が残らない（`pipe_poller_test.rs` の `Weak::upgrade().is_none()`）。源が waker を起こさずに落とすと、poller と future も落ちる。渡した1回分が実行されずに落ちたとき（止まる poll 役の mailbox に残ったとき、scheduler が受け付けないとき、BehaviorTestKit の kit を捨てたとき）は、外で waker が持たれていても poller を `Done` にして future を落とす（`PipePollState::on_run_dropped`。CodeRabbit の指摘）。
- future が自分の中に持つ状態へ自分の waker をしまい、源がそれを起こさずに落ちると、waker と future が互いを持つので、系が止まるまで poll されず解放もされない（`pipe_to_self` の rustdoc に書いた）。actor にまだ届いていない future を actor の停止で落とすと、原典が止まった actor への結果を dead letters へ送ることと、Rust の future を落とすとその処理が取り消されることの2点で原典から外れるので、そうしない。
- future の `Drop` が poller を起こしても、done の poller は poll しない。

実経路の試験（`typed_pipe_to_self_scheduling_test.rs`）：ロックを持ったままの wake（通常の系と、inline の execution context の系）、自分で wake し続ける間に別のメッセージが進むこと、止まった後の完了が dead letters へ行き解放されること、新しい系で多くの actor が同時に poll 役を起こしても結果が全部届くこと、系が終わった後の wake で panic しないこと、系の停止で、源が waker を持ったまま起こさない pending の future が解放されること（`a_pending_future_whose_source_keeps_its_waker_is_released_when_the_system_terminates`）、その後に源がロックを持ったまま wake しても、そのスタックで future が落ちないこと（`a_future_is_not_released_on_the_stack_of_a_wake_under_the_sources_lock_after_the_system_terminated`。c23d2e41b では、前者は解放されず、後者は `Drop` の時点でロックが取れない）、名前を先に取られた系でも、停止の時点で解放済みで、停止の後にロックを持ったまま wake しても破棄が起きず、先に住む actor へは何も渡らないこと（`with_the_pollers_name_taken_first_a_stop_releases_the_pending_future_and_a_later_wake_under_the_lock_drops_nothing`。3bdb7696a では停止の時点で解放されずに落ちる）、系の終了の最中に初めて pipe した future も解放されること、停止で解放する future の1つの `Drop` が panic しても、ほかの future が解放されること（`a_stop_releases_every_pending_future_although_the_drop_of_one_panics`。解放を1件ずつ `execution_host().catch` で包まない版では落ちる）、`Drop` が、落とすと panic する payload で panic しても、ほかの future が解放されること（`a_stop_releases_every_pending_future_although_a_drop_panics_with_a_payload_that_panics_too`、BehaviorTestKit でも同じ試験。上げない payload を捕まえずに落とす版では落ちる）、`/system/pipe-to-self` を先に取った別の actor へ poll が渡らず結果が一度だけ届くこと（先住の actor は生の `Message` を型の変換の前に報告し、対照のメッセージで報告が動くことを確かめる。名前で引いて渡す版では、先住の actor が `PollPiped` を受けたことを対象の時間切れとは別に検出する）。`behavior_test_kit_pipe_to_self_test.rs` の `a_test_kit_dropped_with_a_queued_run_releases_the_future` は、自分を wake して Pending を返した future を run_one の前に kit ごと捨てたとき解放されることを確かめる（d24aa1fb57 では残る）。`a_test_kit_dropped_releases_the_future_whose_source_keeps_its_waker_and_a_later_wake_under_its_lock_releases_nothing` は、kit を捨てたときに源が持つ waker の future が解放され、後でロックを持ったまま wake してもそのスタックで落ちないことを確かめる（`PipeHandle::release` を何もしない形にすると、この試験と実経路の2件が落ちる）。旧版（f2e3fefa73）では、ロックを持ったままの wake が時間切れになり、自分で wake し続ける future が actor を占有する。poll 役の遅らせを外すと、inline の execution context の系の試験が止まる。

## Quint の合格条件（`crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt`）

(a) 壊した版：`scripts/quint_fixtures/typed_pipe_to_self.py` の8つの変異と `scripts/quint_fixtures/typed_pipe_to_self_parked_run.py` の1つの変異は、どれも `quint run --invariant invariant --max-steps 8 --max-samples 5000 --seed 0x2468` で `[violation]` になり、正しい仕様は `[ok]` になる。各変異には `violates`（破る不変条件と、固定の seed の模擬で最初に破れる action）を登録し、`scripts/quint_run_fixtures.py` が確かめる。

| 変異 | 破る不変条件 | Rust の再生が最初に食い違う action と差 |
|---|---|---|
| `loses_wake_during_poll`（`pendingPollEndStep` の `Notified` で `again` を `false` にし poll 中の wake を失う） | `wakeDuringPollIsKept`（init で） | `completeReentrant(Ok)`：期待 handled `[]`、実際 `["ok"]` |
| `maps_outside_the_actor`（関数を完了したところで動かす） | `everyResultRunsOrIsDeadLettered`（`completeBehindStop` で） | `completeBehindStop(Ok)`：期待 mapRuns 1、実際 0 |
| `keeps_the_done_future`（送った後も future を持つ） | `onlyPendingFutureIsKept`（`pipeReady` で） | `pipeReady(Ok)`：期待 live 1、実際 0 |
| `polls_on_every_wake`（wake ごとに poll を渡し、どの番でも poll する） | `onlyIdleSchedulesOnWake`（init で） | `wakeTwice`：期待 polls 3、実際 2 |
| `keeps_the_future_at_system_stop`（系の停止で pending の future を源の waker に残す） | `aSystemStopReleases`（init で） | `stopSystem`：期待 live 1、実際 0 |
| `releases_only_with_the_pollers_name`（名前を先に取られた系の停止で解放しない） | `stopLeavesNoPendingFuture`（`stopSystem` で） | `stopSystem`：期待 live 1、実際 0 |
| `map_failure_skips_supervision`（関数の失敗を監督へ渡さない） | `restartsOnEveryMapFailure`（`pipeReady` で） | `complete(MapFails)`：期待 starts 1、実際 2 |
| `keeps_the_future_when_a_scheduled_run_is_dropped`（未実行の延期 run を破棄しても future を解放しない） | `aDroppedRunReleases`（init で） | `dropScheduledRun`：期待 live 1、実際 0 |
| `parks_run_after_close`（`ParkedRun::close` 後に届いた遅延 run を拒否せず保管する） | `closedParkedHoldsNoRun`（`parkDelayedRun` で） | `parkDelayedRun`：期待 parkedRuns 1、実際 0 |

実装の側でも、`PipePollState::on_pending_poll_end` の `Notified` を `(Self::Idle, PipePollEnd::Wait)` に変えると、正の再生 `typed_pipe_to_self_replays_the_runs` が `reentrantWakeIsKeptTest` の `completeReentrant(Ok)` で落ちる（期待 handled `["ok"]`・polls 3・map_runs 1、実際 `[]`・2・0）。MBT の射影は status・starts・handled・signals・polls・live・mapRuns・deadLettered で、deadLettered は対象の actor 宛ての `AdaptMessage` の `DeadLetter` を数える。`ParkedRun` の閉鎖と遅延 park の順序は `parked_run_test.rs` の `parked_run_replays_the_close_and_park_orderings` で live・parkedClosed・parkedRuns を射影して再生する。

(b) 各 action は run で1回以上起きる：`pipeReady`（readySuccessTest ほか）、`pipePending`、`complete`（laterCompletionTest）、`completeReentrant`（reentrantWakeIsKeptTest）、`wakeSpurious`（laterCompletionTest）、`wakeTwice`（duplicateWakesHandOneRunOverTest）、`stopSystem`・`wakeAfterStop`（systemStopReleasesThePendingFutureTest、aFuturePipedAfterTheStopIsReleasedWhereItIsPipedTest）、`takePollerName`（aStopReleasesThePendingFutureWhenThePollersNameWasTakenTest）、`completeBehindStop`（resultBehindStopIsDeadLetteredTest）、`stopActor`（resultAfterStopIsDeadLetteredTest）、`dropSource`（droppedSourceReleasesFutureTest）、`tellMessage`（mapFailureRestartsTest）。`deliver`・`stayIdle`・`released` はこれらの中で起きる。

(c) 状態・action と本番コードの対応：

| Quint | Rust |
|---|---|
| `wakeStep`・`pollStartStep`・`pollEndStep`・`runDropStep`・`stopStep`、`Idle`・`Scheduled`・`Polling`・`Notified`・`Done` | `PipePollState::on_wake`・`on_poll_start`・`on_poll_end`・`on_run_dropped`・`on_system_stop`（`crates/fraktor-actor-typed-domain/src/context/pipe_poll_state.rs`） |
| `drive`・`live`・`polls` | `PipePoller` の状態と future の置き場（`crates/fraktor-actor-typed/src/internal/context/pipe_poller.rs`） |
| `stopSystem`（系の停止） | MBT では `/system/pipe-to-self` を止める。`PipePollActor::post_stop` が `PipeHandles::close` で受け取った `PipeHandle` を `release` し、`PipePoller::stop` が future を解放する |
| `takePollerName`（名前の先取り） | MBT では最初の pipe の前に、受けたものを数える classic actor を `/system/pipe-to-self` に置く。poll 役は `PipeToSelfPoller::start` で `pipe-to-self-1` に始まり、`stopSystem` はそれを止める。先に住む actor が受けた数は、各段の観測で 0 であることを確かめる |
| `wakeAfterStop`（停止の後の wake） | 源が持っていた waker で wake する。poller は `Done` なので何も渡さない |
| `pipePending` の停止の後の分岐（`released`） | `PipeToSelfPoller::keep` が閉じた `PipeHandles` から返された handle をその場で `release` する |
| 後の番（各 action の中の run） | `PipePollActor`（`crates/fraktor-actor-typed/src/internal/adapter/pipe/poll_actor.rs`）が受ける `PollPiped` と、`PipedRun::run` |
| `deliver`（関数は actor の中で動く） | `ActorContextAdapter::pipe_to_self_erased` が送る `AdaptMessage` と `ActorAdapter::with_safely_adapted` |
| `completeBehindStop`・`stopActor` 後の `complete`、`deadLettered` | 止まった actor へ送った `AdaptMessage` は dead letters へ行く（kernel の mailbox） |
| `starts`・`signals`（再起動） | `Behaviors::supervise(..).on_failure(restart)` と `Signal::PreRestart` |

(d) 検査の規模：`quint-verify/typed_pipe_to_self.json` は `max_steps` 5（Full は 6）。pipe は同時に1つ、actor は1つ、監督は `restart` だけを見る。各 action はそこで系を落ち着くまで動かすので、後の番は action の中で起きる。止まっていない actor へ別の actor から pipe する経路、`Stop` や `Resume` の監督、関数の中での `pipe_to_self` の再入、poll 役の tick への遅らせ（Rust の実経路の試験で見る）は見ない。

## 原典のケースとの差

- `ActorContextPipeToSelfSpec.scala:48-71` の handle adapted null と `ActorContextPipeToSelfTest.java:71-116` の handleAdaptedNull は除外した（オーナー承認、オーナー承認。変換の関数は `T` を返し、Rust の型は null を表せない。代わりに、値の無い結果（`Ok(None)`）でも関数が呼ばれ、返した `None` がメッセージとして届くことを確かめる（`handle_adapted_none`、台帳では数えない）。
- 原典は `pipe-to-self-spec-dispatcher`（`PinnedDispatcher`）で動く actor の関数がそのスレッドで動くことを名前で確かめる（`ActorContextPipeToSelfSpec.scala:99`、`ActorContextPipeToSelfTest.java:156-157`）。移植も、試験キットの系の `Dispatchers` に `ChannelBoundary` の executor で pinned として登録し、同じ名前の前方一致で確かめる（差は無い）。別のスレッドで完了した future の関数がそのスレッドで動かないことは、補助の試験 `the_scala_dsl_actor_context_pipe_to_self_must_run_the_function_in_the_actor`・`runs_the_function_in_the_actor`（台帳では数えない）で確かめ、関数を完了したところで動かす版ではこの2件が落ちる。完了済みの future でも `pipe_to_self` の中では関数が動かないことは `typed_pipe_to_self_mbt_test.rs` の `a_ready_result_is_not_adapted_inside_pipe_to_self` で確かめる。
