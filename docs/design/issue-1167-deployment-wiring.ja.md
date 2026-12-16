# #1167 deployment の mailbox・dispatcher をアクターの生成に使う

[English](./issue-1167-deployment-wiring.md) | 日本語

## 目的

`pekko.actor.deployment` の節の `mailbox` と `dispatcher` で、生成するアクターの `Props` を上書きする。原典（Pekko v2.0.0）は `LocalActorRefProvider.actorOf` でこれを行う。fraktor は `Deployer` の値を持つが、生成では引いていなかった（#195 の設計 §2.3 で範囲外とした配線）。`ActorMailboxSpec`（#196）の原典 33 件のうち 20 件は、この上書きで選ばれるキューを確かめる。

## 節の渡し方

- `Deployer` を `Setup` にする。利用者は `Deployer::from_sections` で作った値を `ActorSystemSetup::with_setup` で渡す。原典は HOCON の `pekko.actor.deployment` を `Deployer` の構築で読む（`ActorRefProvider.scala:407`、`Deployer.scala:244-250`）。移植は型付きの節を受け取る（#195 と同じ）。
- `ActorSystem` の起動で `Executor` に複製を置く。`DispatchSettings`・`Dispatchers` と同じく、起動の後の変更は届かない。

## 引き当て

原典は `deployer.lookup(path)`、すなわち `lookup(path.elements.drop(1))` で引く（`Deployer.scala:252`）。先頭の要素（`user` か `system`）を落とし、残りの要素で索引を引く。移植は `Deployer::deployed_props(path, props)` にこの規則をまとめる。

## 上書きの表

`ActorRefProvider.scala:691-708` の表と、移植の扱いを対応させる。`Deploy.NoDispatcherGiven` と `Deploy.NoMailboxGiven` は、移植の `Deploy` では空文字である（`deploy_value.rs`）。

| 原典の行 | 節の dispatcher | 節の mailbox | 原典の結果 | 移植 |
|---|---|---|---|---|
| 694 | 無し | 無し | `props` | 同じ |
| 695 | `..` | 無し | `props.withDispatcher(parentDispatcher)` | `props.with_dispatcher("..")`。#256 の残差（親の dispatcher の継承は未実装）として、未登録の dispatcher で拒否する |
| 696 | 名前 | 無し | `props.withDispatcher(dsp)` | 同じ |
| 697 | 無し | 名前 | `props.withMailbox(mbx)` | 同じ |
| 698 | `..` | 名前 | `props.withDispatcher(parentDispatcher).withMailbox(mbx)` | 695 と同じく `..` のまま渡す |
| 699 | 名前 | 名前 | `props.withDispatcher(dsp).withMailbox(mbx)` | 同じ |
| 701-707 | 節が無い | | `props`（`..` なら親の dispatcher） | `props`。`..` は 695 と同じ |

上書きは同じ節を何度当てても同じ結果になる（どちらの値も節の値で置き換えるだけ）。移植は、同じ生成で入口の検証と内側の生成が別々に当てても結果が変わらないことを、この性質に頼る。

上書きの後に、原典と同じ順で設定を検証する（`ActorRefProvider.scala:711-726`）。移植では `Executor::verify_configuration` である。

## ルーターの分岐

原典の `actorOf` は、`props.deploy.routerConfig` が `NoRouter` のときだけ上の表を使う（`ActorRefProvider.scala:675-726`）。ルーターの分岐（`ActorRefProvider.scala:728-762`）は、節の `routerConfig` を `withFallback` で重ねるだけで、節の dispatcher と mailbox では上書きしない。移植も、`Props` にルーター（`router()` か `group_router()`）があるときは上書きしない。節の `router` を生成に使う配線（`FromConfig`）はこの issue の範囲外とし、#1168 で扱う。

Pool の routee は、原典では `Pool.newRoutee` が head の `context.actorOf` で作り（`RouterConfig.scala:212`）、`lookupDeploy = true` で同じ表を通る。上書きの結果が設定に合わなければ、`context.actorOf` が `ConfigurationException` を投げ、Pool の生成が失敗する。移植の `start_pool_routees` は routee の生成の失敗を捨て、routee の少ない Pool を成功として返す。そこでこの issue では routee に節を当てず、head が検証した `Props` のまま作った。失敗を Pool の生成へ返す直しと、routee への節の適用は #1186 で行った（`docs/design/issue-1186-pool-routee-deployment.md`）。

## 生成の入口

原典は `system.actorOf` も `context.actorOf` も `lookupDeploy = true` で同じ経路を通る（`dungeon/Children.scala:321-328`）。移植の入口と、引き当てに使う path は次のとおり。

| 入口 | path | 変更 |
|---|---|---|
| `try_spawn_user` | `/user/<名前>` | 検証の前に上書きする |
| `spawn_named_child_under` | `<親>/<名前>` | 検証の前に上書きする |
| `try_spawn_child_from_weak`（名前あり） | `<親>/<名前>` | 入口の検証の前に上書きする |
| `try_spawn_child_with_origin`（名前なし） | `<親>/<生成した名前>` | 名前を先に生成し、その path で上書きしてから検証する。これまで呼び出し元が仮の `$generated` で検証していたのをここへ移す。仮の名前では、`/parent/*d` のような接尾辞の節で、実際の名前と引き当てがずれるため |
| `start_pool_routees`（Pool の routee） | | #1186 で、head の登録の前に routee の path で節を引いて検証するようにした |
| `spawn_pool_routee`（`AdjustPoolSize` で足す routee） | | #1186 で、節を引いて検証し、拒まれれば head の失敗にするようにした。head は `actor_of_with_strategy` ではなくこの入口を使う |
| `try_spawn_test_actor` | | 上書きしない。原典の `TestActorRef` は `LocalActorRef` を直接作り、`deployer` を引かない（`TestActorRef.scala:33-34`） |

## 試験

`crates/fraktor-actor/tests/deployment_wiring_test.rs` で、公開の `ActorSystem` から確かめる。

- 節の mailbox（有界）で、あふれが `DeadLetter` になる。節の無い同じ `Props` ではあふれない。
- 節の mailbox が `Props::with_mailbox` に勝つ（原典 697）。
- 節の dispatcher で dispatcher の要件が効き、要件に合わない `Props` の生成を `ConfigurationException` で拒否する（原典 696 の後の 711-726）。
- 子の生成（名前あり、名前なしで `*` の節）でも上書きする。
- ルーターの `Props` には節を当てない。
- routee の path に合う節の扱いは #1186 の試験で確かめる。
- `..` の節は、未登録の dispatcher として拒否する。

MBT は対象外とする。設定の解決であり、状態の順序や並行性に関わらないため。
