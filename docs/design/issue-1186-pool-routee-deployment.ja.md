# #1186 Pool の routee に deployment の節を当て、拒否を捨てない

[English](./issue-1186-pool-routee-deployment.md) | 日本語

## 目的

Pool の routee の生成で `pekko.actor.deployment` の節を引き、上書きの結果が設定に合わなければ、routee の欠けた Pool を成功として返さずに生成を拒む。#1167 では、`start_pool_routees` が routee の生成の失敗を捨てるため、routee に節を当てなかった。

## 原典の入口ごとの見え方と、移植の対応

原典（Pekko v2.0.0）は routee を `RoutedActorCell.start` の `pool.newRoutee` → head の `context.actorOf` で作る（`routing/RoutedActorCell.scala:114-128`、`routing/RouterConfig.scala:212`）。`context.actorOf` は `lookupDeploy = true` で節を引く（`ActorRefProvider.scala:691-708`）。`start` は `RepointableActorRef.point` の中で走るため、拒否の見え方は Pool を作った入口で分かれる。

| 原典の入口 | 原典の見え方 | 移植の入口 | 移植の見え方 |
|---|---|---|---|
| `context.actorOf`（`async = false`、`dungeon/Children.scala:59-62`） | `initialize` が同期に `point(false)` を呼ぶ。routee の `ConfigurationException` は `LocalActorRefProvider.actorOf` の `try`（`ActorRefProvider.scala:745-762`）で router と routee の dispatcher・mailbox を並べた `ConfigurationException` に包まれ、呼び出し元へ投げられる | `ActorContext::actor_of`・`actor_of_with_strategy`、`WeakActorSystem::try_spawn_child`・`spawn_child` | 同じ。head を登録する前に拒み、`ActorCreationError::Configuration` を返す（`actor_of_with_strategy` と `spawn_child` は panic） |
| `system.actorOf`（`async = true`、`ActorSystem.scala:944-958`） | ref はすぐ返る。guardian が `Supervise` を処理するとき `point(catchFailures = true)` が走るが、`catchFailures` は `newCell` だけを包み、routee を作る `cell.start()` は包まない（`RepointableActorRef.scala:112-131`）。拒否は guardian の `systemInvoke` の失敗になる | `ActorSystem::actor_of`・`try_actor_of`・`actor_of_named` | 同じ（#1205 で原典に合わせた）。ref をすぐ返し、user guardian の番で routee を用意する。拒否は `guardian_failed` で guardian の失敗にし、系が止まる。設計は `docs/design/issue-1205-top-level-async-spawn.md` |
| 実行時の追加（`ResizablePoolCell`、`AdjustPoolSize`、`RoutedActorCell.scala:210` 付近） | head の受信の中の `context.actorOf` が投げ、head の失敗として監督される | `RouterHeadActor` の `AdjustPoolSize` → `ActorContext::spawn_pool_routee` | 同じ。節を引き、拒まれれば head の受信の panic（失敗として監督） |

## 作り

- `Executor::try_spawn_router` は、head の mailbox を作ったあと、head を登録する前に `prepare_pool_routees` で初めの routee を 1 つずつ用意する。routee の path（`<head>/$N`）を決め、節で上書きした `Props` を `verify_configuration` で検証し、routee の mailbox を作る。原典の順（head の mailbox、routee ごとに検証と mailbox）に合わせた。
- routee の検証が合わないとき、または routee の mailbox の queue factory が投げたとき（`ActorRefProvider.scala:720-725` の `ConfigurationException`、投げた値を原因に持つ）は、原典の外側の文面（`configuration problem while creating [<head>] with router dispatcher [...] and mailbox [...] and routee dispatcher [...] and mailbox [...]`）で routee の `ConfigurationException` を包んで返す。head も routee も登録しない。#722 で routee の queue factory の失敗だけ値をそのまま巻き戻していた（head が登録されたまま残る）扱いは、これで消した。
- `PoolRoutees` は、用意した routee（path・`Props`・作った mailbox）の列を持つ。`start_pool_routees`（同期の生成のその場と、外からの生成の `point_child`）はその mailbox で routee を登録する。検証も mailbox の生成も済んでいるため、残る失敗は系の終了（`is_terminated()`）だけである。
- `spawn_pool_routee`（`AdjustPoolSize`）は節を引いて検証し、拒まれれば、queue factory が投げたときも含めて `ConfigurationException` で panic する（head の失敗）。

## 試験

`crates/fraktor-actor/tests/deployment_wiring_test.rs`：

- `/pool/*` の節の mailbox（有界）が routee に効く。
- `/pool/*` の節が未登録の dispatcher を指すと、`system.actor_of_named` が `Configuration` で拒み、文面に `with router dispatcher [` を含み、名前 `pool` が空いたままになる。
- 親の `context.actor_of` で作る Pool も同じく拒まれる。
- `AdjustPoolSize` で足した routee にも節の mailbox が効く。

`crates/fraktor-actor/tests/actor_creation_configuration_test.rs`：

- routee の mailbox の queue factory が投げると、`system.try_actor_of` と親の `context.actor_of` が、router の文面の `ConfigurationException` で拒む。原因は routee の `ConfigurationException` で、その原因は投げた値。名前 `pool` は空いたまま。

MBT：`crates/fraktor-actor/specs/router_mailbox_selection.qnt` の `refusedRouteeLeavesNoPoolTest`。入力 `routeeDeployment`（routee の節が未登録の dispatcher を指す）と `routeeQueueThrows`（routee の節が、queue factory が投げる mailbox を指す）を持つ。負の対照は `withRefusedRouteeDropped`・`withGrowthRefusalIgnored`・`withRefusedRouteeQueueUnwound`（queue factory の失敗で head が登録されたまま残る、直す前の版）で、Rust の再生 `router_mailbox_selection_mbt_test` が退ける。
