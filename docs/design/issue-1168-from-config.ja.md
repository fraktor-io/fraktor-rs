# #1168 deployment の router（FromConfig）でルーターを生成する

[English](./issue-1168-from-config.md) | 日本語

## 目的

`pekko.actor.deployment` の節の `router` で、ルーターの `Props` のルーターを決める。原典（Pekko v2.0.0）は `LocalActorRefProvider.actorOf` のルーターの分岐（`ActorRefProvider.scala:728-731`）で、節の `routerConfig` を `withFallback` で重ねる。`FromConfig` の `Props` は、この重ね合わせで節の `router`・`nr-of-instances`・`routees.paths` を受け取る。#1167 はルーターでない生成に節の `dispatcher`・`mailbox` を当てたが、ルーターの分岐は節を使わないまま残した（`docs/design/issue-1167-deployment-wiring.md` の「ルーターの分岐」）。

## FromConfig に当たる型

`kernel::actor::FromConfig` を足す。原典の `class FromConfig(resizer, supervisorStrategy, routerDispatcher)`（`routing/RouterConfig.scala:305-345`）を、この移植の `RouterConfig`（#194）と同じく、検証が読む値に絞った形である。

```rust
pub struct FromConfig {
  pub router_dispatcher: Option<String>,
}
```

- `Props::with_from_config(FromConfig)` は原典の `Props.withRouter(FromConfig)`（`FromConfig.props(routeeProps)`）に当たる。`with_router`・`with_group_router` と同じく、`Props` のルーターを置き換える。
- `resizer` と `supervisorStrategy` を持つ（`with_resizer`・`with_supervisor_strategy`、#1217）。原典の `FromConfig` は Pool なので、節の Pool は `FromConfig` の値も `overrideUnsetConfig` の規則で写す。

`Props` のルーターは、無し・Pool・Group・`FromConfig` の4通りになる。生成の分岐（`try_spawn_user`・`spawn_child_at` など）は、`Props::has_router` の1つの述語でルーターかどうかを決める。`FromConfig` をルーターと見ないと、routee の factory がそのまま普通のアクターとして作られるためである。

## withFallback の規則

原典は `(router :: deploy.map(_.routerConfig) ::: lookup.map(_.routerConfig)).reduce((a, b) => b.withFallback(a))` で重ねる。中央の `deploy` は `actorOf` の引数で、移植には当たるものが無い（`Props.withDeploy` も無い）。したがって移植の規則は `節の router.withFallback(Props のルーター)` である。`Deploy::routed_props` にまとめ、`Deployer::deployed_props` がルーターの `Props` に当てる。

| 節 | 原典 | 移植 |
|---|---|---|
| 節が無い | `Props` のルーターのまま | 同じ |
| `router = from-code` | `NoRouter.withFallback(other) = other`（`RouterConfig.scala:373`）。`Props` のルーターのまま | 同じ |
| Pool の種類 | 節の Pool が勝つ。`overrideUnsetConfig`（`RouterConfig.scala:116-133`）は、節に無い `supervisorStrategy` と `resizer` だけを `Props` の Pool から写す | 節の Pool（種類・`nr-of-instances`・`resizer`・`pool-dispatcher`）にし、節に無い `supervisorStrategy` と `resizer` を `Props` の Pool か `FromConfig` から写す（#1217）。`router_dispatcher` は `None`（既定の dispatcher） |
| Group の種類 | 節の Group が勝つ。`Group.withFallback` は既定の `this`（`RouterConfig.scala:94`）。Pool の `Props` でも Group になる | 節の Group（種類・`routees.paths`）にする。`router_dispatcher` は `None` |

- 節の Pool・Group は、原典の `Config` を取るコンストラクター（`RoundRobinPool.this(config)` など）で作られ、どれも `routerDispatcher` を読まない（既定の `Dispatchers.DefaultDispatcherId`）。`overrideUnsetConfig` も `routerDispatcher` を写さない。したがって `Props` のルーター（`FromConfig` を含む）の head の dispatcher は、節が Pool か Group なら捨てられる。移植も捨てる。
- `nr-of-instances` が 0 以下のとき、原典の `RoutedActorCell.start` は routee を作らない。移植は 0 に丸める（`DeployedRouter::Pool` は負の値を書かれたまま持つ）。
- ルーターの分岐では、#1167 のとおり節の `dispatcher`・`mailbox` で上書きしない。
- ルーターでない `Props` は、節の `router` を使わない（原典の分岐は `props.deploy.routerConfig` が `NoRouter` のときルーターでない側へ行く）。

上書きは同じ節を何度当てても同じ結果になる（節が Pool か Group なら節の値で置き換え、`from-code` なら何もしない）。移植は、同じ生成で入口の検証と内側の生成が別々に当てても結果が変わらないことを、#1167 と同じくこの性質に頼る。

## 重ね合わせで落ちる値

次の値は、この移植の型に入れる場所が無く、重ね合わせで落ちる。まだ落ちる値（下で「戻した」と書いていないもの）は、`docs/pekko-differences/` に行を足し、issue で扱う。

- （#1217 で戻した）節の `resizer` と `pool-dispatcher`、`FromConfig.withResizer`・`withSupervisorStrategy`、`overrideUnsetConfig` が写す `supervisorStrategy`・`resizer`。`RouterConfig` と `FromConfig` が持ち、`Deploy::routed_props` が重ねる。routee は Pool の `supervisorStrategy` で監督され（未設定なら `Pool.defaultSupervisorStrategy`）、`pool-dispatcher` のある節では `pekko.actor.deployment.<path>.pool-dispatcher` の dispatcher で動く（`Pool.enrichWithPoolDispatcher`）。resizer が Pool の大きさを変える振る舞いは #1357。
- 節が ConsistentHashing で `Props` のルーターが別の種類の Pool か Group のとき、原典の `ConsistentHashingPool.withFallback`・`ConsistentHashingGroup.withFallback`（`ConsistentHashing.scala:357-361・427-431`）は `IllegalArgumentException` を投げる。`ActorCreationError` にこの区分が無いので、移植は節の ConsistentHashing を使う。`hashMapping` は移植の型に無い（#1218）。

節が Balancing・ConsistentHashing・TailChopping のルーターを選ぶと、移植はコードで書いた `Props` と同じく、配送の口を持たない head を作る（`routing_logic_for_pool`・`routing_logic_for_group` が `None` を返す）。原典はどの種類も配送して生成を拒まないので、移植独自の誤りで拒むことはせず、振り分けの実装を #1254 で扱う。

## 解決しない FromConfig の失敗

節が無いか `from-code` のとき、`FromConfig` が残る。原典では次の順で失敗する。

1. routee の dispatcher と head の dispatcher（`FromConfig` の `routerDispatcher`）の有無（`ActorRefProvider.scala:733-737`）。
2. `try` の中で head と routee の mailbox の型を引き（`ActorRefProvider.scala:745-751`）、`RoutedActorRef` のコンストラクターが `BalancingDispatcher` を拒んでから `FromConfig.verifyConfig` が `ConfigurationException("Configuration missing for router [$path] in 'pekko.actor.deployment' section.")` を投げる（`RoutedActorRef.scala:49-53`、`RouterConfig.scala:322-323`）。
3. `catch` が包み直し、`configuration problem while creating [$path] with router dispatcher [..] and mailbox [..] and routee dispatcher [..] and mailbox [..]` を外側の文面にする（`ActorRefProvider.scala:754-759`）。

移植の `Executor::verify_configuration` は、`FromConfig` の `router_dispatcher` を head の dispatcher として Pool と同じ検証を通し、最後に 2 の例外を原因とする 3 の `ConfigurationException` を返す。dispatcher や mailbox の誤りが先に勝つのは原典と同じである。

`try_spawn_test_actor` と `spawn_pool_routee` は `deployed_props` を通らないが、`verify_configuration` を通るので、`FromConfig` の `Props` はそこで拒まれる。`start_pool_routees` と `spawn_pool_routee` が受け取るのは、ルーターを外した routee の `Props` である。

## 試験

原典の試験のうち、`FromConfig` か節のルーターを使うケースを、公開の `ActorSystem` と `GetRoutees` で確かめる。原典の `routerConfig(ref)` は `RoutedActorCell` の内部を読むが、移植には読む口が無いので、`GetRoutees` の返す routee の数・種類・path と、配送の振る舞いで代える。試験専用の口は足さない。

`crates/fraktor-actor/tests/configured_local_routing_spec.rs`（原典 `ConfiguredLocalRoutingSpec`、9件）:

| 原典のケース | 移植 |
|---|---|
| be picked up from Props | 移す。節の無い path で `RoundRobin` の 12 routee が順に1通ずつ受ける |
| be overridable in config | 移す（#1217）。節の `RandomPool(4)` の routee が、節の `pool-dispatcher` の id に登録した dispatcher で動く |
| use routees.paths from config | 移す。Pool の `Props` が節の `random-group` で、`routees.paths` の2つの `ActorSelection` を routee にする |
| be overridable in explicit deployment | 移さない。`Props.withDeploy` が無い |
| be overridable in config even with explicit deployment | 移さない。`Props.withDeploy` が無い |
| fail with an exception if not correct | 移す。節の無い `FromConfig` を `ConfigurationException` で拒む |
| not get confused when trying to wildcard-configure children | 移さない。原典は routee の名前 `$a`・`$b`・`$c` を確かめるが、移植の生成する名前は `$<番号>` である |
| support custom router | 移さない。FQCN で読む利用者のルーターが無い |
| load settings from config for local child router of system actor | 移さない。公開の `systemActorOf` が無い（#1212 で足す） |

`crates/fraktor-actor/tests/routing_spec.rs`（原典 `RoutingSpec`、12件）のうち、節のルーターに関わる4件:

| 原典のケース | 移植 |
|---|---|
| use configured nr-of-instances when FromConfig | 移す。`FromConfig` が節の 3 routee で作られ、停止を監視できる |
| use configured nr-of-instances when router is specified | 移す。`RoundRobinPool(2)` が節の 3 routee になる |
| throw suitable exception when not configured | 移す。文面に path の名前を含む |
| allow external configuration | 移す。節だけを持つ別の系で `FromConfig` を作れる |

ほかの8件（resizer、supervisorStrategy、routee の除去、`context.actorOf` の同期の起動、ルーターでない送信）はこの issue の範囲外である。

## MBT

対象外とする。設定の解決であり、生成の順序や状態の遷移に関わらない。`router_mailbox_selection.qnt` が扱う head と routee の mailbox の選び方は、解決の後の `Props` に対して今までどおり働く。
