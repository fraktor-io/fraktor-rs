# #1181 debug.lifecycle の監督・起動・再起動・停止完了のログ

[English](./issue-1181-lifecycle-debug.md) | 日本語

[#1181](https://github.com/fraktor-io/fraktor-rs/issues/1181) の直し方を記録する。#669（`stopping`）と #1180（`now watched by`・`no longer watched by`）の続きで、`pekko.actor.debug.lifecycle` に当たる `DebugSettings::with_lifecycle` に従う残りのログを戻す。

## 原典と現行の照合

| ログ | Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`） | fraktor-rs `main`（`dde045c25`） |
| --- | --- | --- |
| `now supervising <子>` | 親が子の `Supervise` を処理するとき、`isTerminating` でなければ `handleSupervise` のあとに出す。送信元は親のパスと親のアクター型（`ActorCell.scala:712-719`）。子の `init` は自分に `Create` を、親に `Supervise` を送る | 出さない |
| `started (<インスタンス>)` | `create` で `preStart` と `checkReceiveTimeout` のあと（`ActorCell.scala:661-675`） | 出さない |
| `restarting` | `faultRecreate` で、子を待っていないとき、`preRestart` の前（`dungeon/FaultHandling.scala:98-99`） | 出さない |
| `restarted` | `finishRecreate` で `postRestart` と `checkReceiveTimeout` のあと、生き残った子の再起動の前（`dungeon/FaultHandling.scala:288-290`） | 出さない |
| `stopped` | `finishTerminate` で watcher への通知と `unwatchWatchedActors` のあと、フィールドを消す前（`dungeon/FaultHandling.scala:268-271`） | 出さない |

## 直し方

5 つとも `SharedTables::publish_debug`（`executor_value.rs`）で、送信元をそのアクターのパス、型を `ActorEntry::log_class` にして出す。`started` のインスタンスの表示は、JVM の `toString`（`クラス名@ハッシュ`）に当たるものが無いので、アクター型の名前（`core::any::type_name`）にする。

`now supervising` の時点は、原典と同じく親が子の `Supervise` を処理する番にする。fraktor の子の始め方は 2 つある。

- `WeakActorSystem::try_spawn_child` と `system_actor_of`（`SpawnOrigin::External`）は、すでに親へ `Supervise` を送り、親の番で子の mailbox を指す。ここで `handle_supervise` が出す。親が cell を持たないガーディアンなら、番が無いので、子を指したその場で出す。
- `ActorContext::actor_of`、`ActorSystem::actor_of`、`TestActorRef`（`Explicit`・`Inherited`）は、子の mailbox を最初から指した状態で作り、`Create` だけを送っていた。原典の `init` と同じく、`Create` のあとに親へ `Supervise` を送るようにした。子の mailbox はもう指されているので、親の番の `point_child` は何もせず、ログだけが残る。親が止まりかけていれば、原典と同じくログを出さない（`abort_unstarted_child` も、指された mailbox には何もしない）。親がガーディアンなら、その場で出す。

はじめは、親の実行中に作られた子の行を保留のリストに置き、親の `invoke`・`system_invoke` の終わりに出す形を試した。これは、原典の「子の `Supervise` を親の `Create` のあとに処理する」という system message の順を、ログのためだけに別の状態で真似る迂回だった。原典どおり `Supervise` を送れば、親の system message の順がそのまま時点を決めるので、保留のリストはやめた。

## 検証

- `crates/fraktor-actor/tests/logging_receive_spec.rs` の `an_actor_must_log_supervision_events_if_requested` と `an_actor_must_log_life_cycle_events_if_requested`（原典 `LoggingReceiveSpec.scala:207-229, 255-318`）。どちらも修正前の main で落ちる（`fishForSpecificMessage` の時間切れ）。LifeCycle の1件は `now supervising` の全文が #1332 の表示の差に依存するので、台帳では #1332 が閉じるまで `tests_not_counted` に置き、移植済み・成功に数えない。
- `crates/fraktor-actor/tests/lifecycle_stopping_debug_spec.rs` の `each_start_path_publishes_now_supervising_once_from_the_supervisor` は、`ActorSystem::actor_of`（ガーディアン）、`ActorContext::actor_of`、`WeakActorSystem::try_spawn_child`（親の `Supervise`）、`system_actor_of`（`/system` のガーディアン）の 4 つの始め方で、`now supervising` がちょうど 1 行、正しい送信元から出ることを見る。
- 同じファイルの `parent_logs_started_before_now_supervising_a_child_from_pre_start` は、`pre_start` で子を作る親が `started` を出してから `now supervising` を出すことを見る。子を作ったその場で出す形では落ちる（`["now", "started"]`）。
- `crates/fraktor-actor/tests/fsm_test.rs` の `explicit_failure_stop_with_child_publishes_error_then_stopping_debug` は、lifecycle を有効にした FSM の行の並びに、原典どおり `started`・`now supervising`・`stopped` が加わることを見る。

足した `Supervise` は親の system message の列に入り、親の停止・再起動・子の停止との順序に関わるので、MBT で押さえる。`crates/fraktor-actor/specs/death_watch_debug.qnt`（#1180 の lifecycle の Debug の仕様）に、親の `Supervise` の番を表す変数 `supervision` と 3 つの action を足した。`startParentWithChild` は `pre_start` で子を作る親の `Create` と、そのあとの `Supervise` の番、`spawnFromMessage` はメッセージで作った子の番、`stopThenSpawn` は自分を止めてから子を作った親の番である。`supervisionInvariant` は、`now supervising` が lifecycle が有効なときだけ、親の `started` のあとにだけ出て、止まりかけの親からは出ないことを言う。

`crates/fraktor-actor/tests/death_watch_debug_mbt_test.rs` が `supervisionOrderTest` と `supervisionDisabledTest` を本物の系で再生する。負の対照は 2 つで、どちらも再生が退ける。

- `noSuperviseTest`（`Supervise` を送らない版）：`startParentWithChild` の段で、モデルは `started` だけを期待するが、実装は `now supervising` も出す。
- `logWhileStoppingTest`（親の停止中にも出す版）：`stopThenSpawn` の段で、モデルは `now supervising` を期待するが、実装は出さない。

MBT #1181：bug-1181（`death_watch_debug.qnt` の `supervisionOrderTest`）

## 残る差

- `started` のインスタンスの表示は、JVM の `toString` ではなくアクター型の名前である。
- kernel が文面に入れる子の参照は `Actor[<パス>#<uid>]` で、原典の `TestActorRef` の `TestActor[<パス>]` とは違う（#1332）。
- top-level の子は、原典ではガーディアンが `Supervise` を処理する番で出すが、fraktor のガーディアンは cell を持たないので、子を作ったその場で出す。原典の行はガーディアンのアクター型（`LocalActorRefProvider.Guardian` など）を持つが、fraktor のガーディアンにはアクター型が無いので、型を付けない（どちらも #1205）。
- 原典の LifeCycle の試験は `EventFilter[ActorKilledException](occurrences = 1).intercept` で `Kill` の Error を数える。この系は `EventSinkRegistry` を持たないので、event stream を購読する function ref で `ActorKilledException` の Error を数え、ちょうど 1 件であることを見る。
