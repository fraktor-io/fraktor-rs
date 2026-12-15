# #1291：guardian を親にする生成と system_actor_of を原典どおり非同期にする

[English](./issue-1291-guardian-attach.md) | 日本語

#1205（`docs/design/issue-1205-top-level-async-spawn.md`）で `ActorSystem::actor_of` 系を原典の `attachChild`（`async = true`）に合わせた。同じずれが残っていた入口を、同じ形で直す。

## 原典

- `systemActorOf` は `systemGuardian.underlying.attachChild(props, name, systemService = true)`（`ActorSystem.scala:941-942`）。`actorOf` と同じく `async = true` で、ref はすぐ返り、セルは system guardian が `Supervise` を処理する番に `point(catchFailures = true)` で用意される（`dungeon/Children.scala:63-66`、`ActorCell.scala:730-733`、`RepointableActorRef.scala:112-131`）。
- キューの失敗は `initWithFailure` で子の初期化の失敗になる（`dungeon/Dispatch.scala:117-125`）。system guardian の監督は `systemGuardianStrategy`（`SupervisorStrategy.defaultStrategy`、`ActorRefProvider.scala:539`）なので、`ActorInitializationException` で子を止める。
- Pool の routee は `RoutedActorCell.start` が `catchFailures` の外で作るので、拒否は親の guardian の `systemInvoke` の失敗になり、root の `rootGuardianStrategy` が系を止める（`ActorRefProvider.scala:525-529`）。

## 直す入口

| 入口 | 今まで | 直したあと |
|---|---|---|
| `ActorSystem::system_actor_of`・`WeakActorSystem::system_actor_of` | その場で `point_child` して `now supervising` を出す。キューの失敗は `Err(Configuration)` | ref を返し、system guardian の番（`ManualTask::SystemGuardianSupervise`）で開始する。キューの失敗は初期化の失敗、Pool の routee の拒否は system guardian の失敗 |
| `WeakActorSystem::try_spawn_child`・`spawn_child` で親が組み込みの `/user` | 同上 | ref を返し、user guardian の番（`ManualTask::UserGuardianSupervise`）で開始する。失敗の見え方は `actor_of` と同じ |
| 同じで親が `/system` | 同上 | system_actor_of と同じ |

名前・状態・設定の検査は今までどおり呼び出し元で `Err` を返す（原典の `makeChild` と `LocalActorRefProvider.actorOf` が投げる）。

## 作り

- `try_spawn_child_from_weak` は、親が組み込みの user guardian か system guardian なら `SpawnOrigin::Attach` で作る。`Attach` は #1205 の段1・段2で入れた「キューの失敗を初期化の失敗にする」「Pool の routee の用意を guardian の番に遅らせる」「head の名前の番号を初めの routee の数から始める」をそのまま使う。`spawn_named_child_under` の「親の記録が無くてよい」「設定の検査を省く（呼び出し元で済み）」の条件は `External` だけでなく `Attach` にも当てる（`origin.is_deferred()`）。
- `/system` の番は `ManualTask::SystemGuardianSupervise(child)`。`ManualExecutor::enqueue_system_supervise` が、system guardian 宛ての通常のメッセージより前に入れる（原典の system message の列が通常の列より先なのと同じ）。`/user` は今までの `enqueue_user_supervise`。
- 番の処理は `supervise_attached(guardian, child)` にまとめた。guardian が止まっていれば子を `abort_unstarted_child` で片付け、そうでなければ `point_child` し、`now supervising` を guardian の名で出す。
- 遅らせた Pool の用意（`PoolPlan`）は親の guardian を持ち、routee の拒否はその guardian を `guardian_failed` で失敗させる。
- `ActorSystemSpec` の「reliably create waves of actors」は、アクターの中から `/user` を親に 50000 の子を3回作る。子ごとに `UserGuardianSupervise` を積むので、`enqueue_user_supervise` が guardian 宛ての封筒を探して列を歩くと二乗になり、試験が時間内に終わらなかった。`ManualQueue` に宛先ごとの封筒の数を持たせ、guardian 宛ての封筒が無ければ列の末尾に入れる。`/user` の番の作業の数も持たせ、「走れる作業があるか」（`has_runnable`）を列を歩かずに決める。番が埋まっている間に `finish_user_turn`・`return_run`・`enqueue` が先頭の `Supervise` の後ろを毎回歩くと、これも二乗になった（CI で 20 秒を超えた。直したあとは手元で 3 秒前後で、変更の前と同じ）。

## 範囲の外

- 親が利用者の与えた guardian（`ActorSystem::with_guardian` などでセルを持つ `/user`）のときは、今までどおり `SystemMessage::Supervise` を送り、キューの失敗は生成の拒否のまま返す。原典では、`guardianProps` を与えた系の `actorOf` は `UnsupportedOperationException` を投げ（`ActorSystem.scala:943-954`）、その guardian の下の子は guardian 自身の `context.actorOf`（`makeChild(..., async = false)`、`dungeon/Children.scala:59-62`）で作る。`async = false` は `point(catchFailures = false)` をその場で呼ぶので、キューの失敗は呼び出し元へ投げられる（`RepointableActorRef.scala:95-101・112-121`）。この親での見え方は原典のその入口と同じなので、`attachChild` に当たる #1291 の対象ではない。
- 親が root guardian のときと、guardian でない親（`External`）のときは変えない。
- `try_spawn_test_actor` は変えない。
- キューを呼び出し元のスレッドで ref を返す前に作ること（#1205 の案 A）は #1292 で直す。

## 検証

- 回帰（`actor_creation_configuration_test.rs`）：`system_actor_whose_mailbox_throws_fails_its_initialization`、`weak_handle_child_of_a_guardian_whose_mailbox_throws_fails_its_initialization`（`/user` と `/system`）、`system_actor_is_supervised_in_the_system_guardians_turn`（`now supervising` は ref を返した時点では出ず、系を回すと出る）、`system_pool_whose_routee_mailbox_throws_fails_the_system_guardian`、`terminating_before_the_system_guardians_turn_releases_the_unstarted_child`。最初の4つは修正前の実装で落ちる。
- MBT：`top_level_attach.qnt` に `attachSystemWith`・`attachSystemPoolWith` と4つの run を足した。`top_level_attach_mbt_test.rs` は `/system` の action を `system_actor_of` で再生する。負の対照は修正前の同期の拒否を表す変異 `refuse_system_queue` を `top_level_attach_rejects_a_refused_system_queue_failure` が退ける。kernel の3つのファイルを main に戻すと正の再生が `attachSystemWith(true)` で落ちることを手元で確かめた。
