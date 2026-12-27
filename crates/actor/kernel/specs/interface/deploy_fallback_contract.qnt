// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a deployment is layered over the props in code, how the deployment section of a path is layered
// over them at the spawn, and what the deployer makes of the resizers of a section.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/Props.scala:198, actor/src/main/scala/org/apache/pekko/actor/Props.scala:203, actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117, actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:173-218, actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:270-292, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-733, actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:94, actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:114-133, actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:322-323, actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:373, actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:151-165, actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361, actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:427-431, actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:80-90
// spec: actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:141-179, actor-tests/src/test/scala/org/apache/pekko/actor/DeployerSpec.scala:93-141, actor-tests/src/test/scala/org/apache/pekko/actor/DeployerSpec.scala:211-214
// Differences: none.
//
// `init` is props with any deployment that the constants below allow, so `quint verify` proves the invariant by
// induction with one step, for walks of any length. An action reads nothing but the props, and each rule reads only what
// the last call wrote, so the other fields need no choice. A replay walks from `start`, the props without a deployment.
//
// The rules of the invariant are small definitions over the parts of the state. Apalache type-checks each definition as
// a whole, and one rule that named fifty fields of the state took it most of a minute.
module deploy_fallback_contract {
  // fraktor-added: a router that sets nothing. It is `NoRouter`, and the start of every other router.
  pure val NO_ROUTER: Router = {
    kind: NoRouter, logic: NoLogic, size: 0, strategy: Unset, resizer: Unset, routerDispatcher: Unset,
    usePoolDispatcher: false, hashMapping: Unset,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:305-312
  pure val FROM_CONFIG: Router = { ...NO_ROUTER, kind: FromConfig }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:161
  pure val ROUND_ROBIN_12: Router = { ...NO_ROUTER, kind: Pool, logic: RoundRobinLogic, size: 12 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:171
  pure val RANDOM_4: Router = { ...NO_ROUTER, kind: Pool, logic: RandomLogic, size: 4, usePoolDispatcher: true }

  // fraktor-added: a pool that sets the strategy and the resizer.
  pure val STRATEGIC_POOL: Router =
    { ...NO_ROUTER, kind: Pool, logic: RandomLogic, size: 3, strategy: Named("stop"), resizer: Named("default-resizer") }

  // fraktor-added: a pool that sets the two dispatchers alone.
  pure val OWN_POOL: Router = {
    ...NO_ROUTER, kind: Pool, logic: SmallestMailboxLogic, size: 5, routerDispatcher: Named("head-dispatcher"),
    usePoolDispatcher: true,
  }

  // fraktor-added: a balancing pool that leaves the strategy unset.
  pure val BALANCING: Router = { ...NO_ROUTER, kind: BalancingPool, logic: BalancingLogic, size: 2 }

  // fraktor-added: a consistent-hashing pool with the mapping of the code.
  pure val HASHING_POOL: Router =
    { ...NO_ROUTER, kind: HashingPool, logic: HashingLogic, size: 3, hashMapping: Named("code-mapping") }

  // fraktor-added: a consistent-hashing pool of a section, which cannot give a mapping.
  pure val SECTION_HASHING_POOL: Router = { ...NO_ROUTER, kind: HashingPool, logic: HashingLogic, size: 6 }

  // fraktor-added: a `FromConfig` that sets the strategy and the resizer.
  pure val CONFIGURED_FROM_CONFIG: Router =
    { ...FROM_CONFIG, strategy: Named("restart"), resizer: Named("code-resizer") }

  // fraktor-added: a group.
  pure val GROUP: Router = { ...NO_ROUTER, kind: Group, logic: RoundRobinLogic, size: 2 }

  // fraktor-added: a consistent-hashing group with a mapping of its own.
  pure val HASHING_GROUP: Router =
    { ...NO_ROUTER, kind: HashingGroup, logic: HashingLogic, size: 2, hashMapping: Named("group-mapping") }

  // fraktor-added: the router of a user.
  pure val CUSTOM: Router = { ...NO_ROUTER, kind: CustomRouter, logic: UserLogic }

  // fraktor-added: the routers that `withRouter` is given.
  pure val ROUTERS: Set[Router] =
    Set(FROM_CONFIG, STRATEGIC_POOL, ROUND_ROBIN_12, HASHING_POOL, HASHING_GROUP)

  // fraktor-added: a configuration without the object of a resizer.
  pure val NO_OBJECT: Object = { held: false, enabled: Unwritten, lower: NoBound, upper: NoBound }

  // fraktor-added: a configuration with an empty object of a resizer.
  pure val HELD_OBJECT: Object = { ...NO_OBJECT, held: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:38-45
  pure val NO_DEPLOYMENT: Deployment = {
    path: "", config: Map(), resizer: NO_OBJECT, exploring: NO_OBJECT, router: NO_ROUTER, scope: NoScopeGiven,
    dispatcher: Unset, mailbox: Unset,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:161
  pure val ROUND_ROBIN_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, router: ROUND_ROBIN_12 }

  // fraktor-added: a deployment that names a dispatcher alone.
  pure val DISPATCHER_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, dispatcher: Named("deploy-dispatcher") }

  // fraktor-added: a deployment that names another dispatcher.
  pure val OTHER_DISPATCHER_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, dispatcher: Named("other-dispatcher") }

  // fraktor-added: a deployment that names a mailbox alone.
  pure val MAILBOX_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, mailbox: Named("deploy-mailbox") }

  // fraktor-added: a deployment with the upper bound of `resizer` alone.
  pure val UPPER_9_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, resizer: { ...HELD_OBJECT, upper: Bound(9) } }

  // fraktor-added: a deployment with the lower bound of `resizer` alone.
  pure val LOWER_2_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, resizer: { ...HELD_OBJECT, lower: Bound(2) } }

  // fraktor-added: a deployment that writes the lower bound 0.
  pure val LOWER_0_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, resizer: { ...HELD_OBJECT, lower: Bound(0) } }

  // fraktor-added: a deployment with both bounds of `resizer`.
  pure val LOWER_2_UPPER_10_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, resizer: { ...HELD_OBJECT, lower: Bound(2), upper: Bound(10) } }

  // fraktor-added: a deployment with the upper bound of `optimal-size-exploring-resizer` alone.
  pure val EXPLORING_UPPER_9_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, exploring: { ...HELD_OBJECT, upper: Bound(9) } }

  // fraktor-added: a deployment that enables the exploring resizer with a lower bound.
  pure val EXPLORING_ON_LOWER_2_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, exploring: { ...HELD_OBJECT, enabled: On, lower: Bound(2) } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:31
  // `Deploy.local`, here with a path and a configuration.
  pure val LOCAL_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, path: "/local", scope: LocalScope, config: Map("a" -> "deploy", "b" -> "deploy") }

  // fraktor-added: a deployment with a scope of a user that knows its first part.
  pure val FIRST_PART_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, scope: JoiningScope({ first: true, second: false }) }

  // fraktor-added: a deployment with a scope of a user that knows its second part.
  pure val SECOND_PART_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, scope: JoiningScope({ first: false, second: true }) }

  // fraktor-added: a deployment with the scope of a user that gives way to every other scope.
  pure val YIELDING_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, scope: YieldingScope }

  // fraktor-added: a deployment with the pool that sets the two dispatchers alone.
  pure val OWN_POOL_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, router: OWN_POOL }

  // fraktor-added: a deployment with the balancing pool.
  pure val BALANCING_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, router: BALANCING }

  // fraktor-added: a deployment with a consistent-hashing pool that gives no mapping.
  pure val HASHING_POOL_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, router: { ...HASHING_POOL, hashMapping: Unset } }

  // fraktor-added: a deployment with a consistent-hashing group that gives no mapping.
  pure val HASHING_GROUP_DEPLOYMENT: Deployment =
    { ...NO_DEPLOYMENT, router: { ...HASHING_GROUP, hashMapping: Unset } }

  // fraktor-added: a deployment with the `FromConfig` that sets the strategy and the resizer.
  pure val FROM_CONFIG_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, router: CONFIGURED_FROM_CONFIG }

  // fraktor-added: a deployment with the group.
  pure val GROUP_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, router: GROUP }

  // fraktor-added: a deployment with the router of a user.
  pure val CUSTOM_DEPLOYMENT: Deployment = { ...NO_DEPLOYMENT, router: CUSTOM }

  // fraktor-added: the deployments that `withDeploy` is given.
  pure val DEPLOYMENTS: Set[Deployment] = Set(
    NO_DEPLOYMENT, ROUND_ROBIN_DEPLOYMENT, OWN_POOL_DEPLOYMENT, BALANCING_DEPLOYMENT, HASHING_POOL_DEPLOYMENT,
    HASHING_GROUP_DEPLOYMENT, FROM_CONFIG_DEPLOYMENT, GROUP_DEPLOYMENT, CUSTOM_DEPLOYMENT, DISPATCHER_DEPLOYMENT,
    OTHER_DISPATCHER_DEPLOYMENT, MAILBOX_DEPLOYMENT, LOCAL_DEPLOYMENT, FIRST_PART_DEPLOYMENT,
    SECOND_PART_DEPLOYMENT, YIELDING_DEPLOYMENT, UPPER_9_DEPLOYMENT, LOWER_2_DEPLOYMENT, LOWER_0_DEPLOYMENT,
    LOWER_2_UPPER_10_DEPLOYMENT, EXPLORING_UPPER_9_DEPLOYMENT, EXPLORING_ON_LOWER_2_DEPLOYMENT,
  )

  // fraktor-added: the paths of props.
  pure val PATHS: Set[str] = Set("", "/local")

  // fraktor-added: the keys of the configuration of props.
  pure val CONFIG_KEYS: Set[str] = Set("a", "b", "c")

  // fraktor-added: the values of the configuration of props. No deployment gives `props`.
  pure val CONFIG_VALUES: Set[str] = Set("deploy", "later", "props")

  // fraktor-added: the bounds of the resizers of props.
  pure val BOUNDS: Set[OptionalBound] = Set(NoBound, Bound(0), Bound(2), Bound(9), Bound(10))

  // fraktor-added: the largest pool or group of props.
  pure val MAX_SIZE: int = 12

  // fraktor-added: the supervisor strategies of the router of props.
  pure val STRATEGIES: Set[Name] = Set(Unset, Named("stop"), Named("restart"))

  // fraktor-added: the resizers of the router of props.
  pure val RESIZERS: Set[Name] = Set(Unset, Named("default-resizer"), Named("code-resizer"))

  // fraktor-added: the dispatchers of the router of props.
  pure val ROUTER_DISPATCHERS: Set[Name] = Set(Unset, Named("head-dispatcher"))

  // fraktor-added: the hash mappings of the router of props.
  pure val HASH_MAPPINGS: Set[Name] = Set(Unset, Named("code-mapping"), Named("group-mapping"))

  // fraktor-added: every value of the key `enabled`.
  pure val SWITCHES: Set[Switch] = Set(Unwritten, On, Off)

  // fraktor-added: every kind of a router.
  pure val ROUTER_KINDS: Set[RouterKind] =
    Set(NoRouter, Pool, BalancingPool, HashingPool, FromConfig, Group, HashingGroup, CustomRouter)

  // fraktor-added: every logic of a router.
  pure val LOGICS: Set[Logic] =
    Set(NoLogic, RoundRobinLogic, RandomLogic, SmallestMailboxLogic, BalancingLogic, HashingLogic, UserLogic)

  // fraktor-added: every scope.
  pure val SCOPES: Set[Scope] = Set(
    NoScopeGiven, LocalScope, YieldingScope, JoiningScope({ first: false, second: false }),
    JoiningScope({ first: false, second: true }), JoiningScope({ first: true, second: false }),
    JoiningScope({ first: true, second: true }),
  )

  // fraktor-added: the dispatchers of props.
  pure val DISPATCHERS: Set[Name] = Set(Unset, Named("deploy-dispatcher"), Named("other-dispatcher"))

  // fraktor-added: the mailboxes of props.
  pure val MAILBOXES: Set[Name] = Set(Unset, Named("deploy-mailbox"))

  // fraktor-added: a section that writes `resizer.enabled = off`.
  pure val RESIZER_OFF: Deployment = { ...NO_DEPLOYMENT, resizer: { ...HELD_OBJECT, enabled: Off } }

  // fraktor-added: a section that enables the exploring resizer.
  pure val EXPLORING_ON: Deployment = { ...NO_DEPLOYMENT, exploring: { ...HELD_OBJECT, enabled: On } }

  // fraktor-added: a section that writes `optimal-size-exploring-resizer.enabled = off`.
  pure val EXPLORING_OFF: Deployment = { ...NO_DEPLOYMENT, exploring: { ...HELD_OBJECT, enabled: Off } }

  // fraktor-added: a section that enables both resizers.
  pure val BOTH_RESIZERS: Deployment = { ...LOWER_2_DEPLOYMENT, exploring: { ...HELD_OBJECT, enabled: On } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:285-292
  // Sections as written that the deployer parses.
  pure val PARSED_SECTIONS: str -> Deployment = Map(
    "none" -> NO_DEPLOYMENT,
    "partialResizer" -> LOWER_2_DEPLOYMENT,
    "resizerOff" -> RESIZER_OFF,
    "exploringOn" -> EXPLORING_ON,
    "exploringOff" -> EXPLORING_OFF,
    "both" -> BOTH_RESIZERS,
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:47-54
  // The sections of the system. `/config` is the one of the spec, and `/hashing` and `/plain` are added.
  pure val SECTIONS: str -> Deployment = Map(
    "config" -> { ...NO_DEPLOYMENT, path: "/config", router: RANDOM_4 },
    "hashing" -> { ...NO_DEPLOYMENT, path: "/hashing", router: SECTION_HASHING_POOL },
    "plain" -> { ...NO_DEPLOYMENT, path: "/plain", dispatcher: Named("section-dispatcher") },
  )

  // fraktor-added: the names of the spawned actors. `someOther` has no section.
  pure val NAMES: Set[str] = Set("config", "hashing", "plain", "someOther")

  // fraktor-added: a name, or the value that stands for none: `NoDispatcherGiven`, `NoMailboxGiven`,
  // `Pool.defaultSupervisorStrategy`, no resizer, and `emptyConsistentHashMapping`.
  type Name = Unset | Named(str)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:52-430
  type RouterKind = NoRouter | Pool | BalancingPool | HashingPool | FromConfig | Group | HashingGroup | CustomRouter

  // fraktor-added: the logic by which a router picks its routees.
  type Logic = NoLogic | RoundRobinLogic | RandomLogic | SmallestMailboxLogic | BalancingLogic | HashingLogic | UserLogic

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:52-285
  type Router = {
    kind: RouterKind, logic: Logic, size: int, strategy: Name, resizer: Name, routerDispatcher: Name,
    usePoolDispatcher: bool, hashMapping: Name,
  }

  // fraktor-added: what a scope of a user carries.
  type Parts = { first: bool, second: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:173-218
  // The trait is open. `JoiningScope` and `YieldingScope` stand for the scopes of users: one takes the parts of
  // the scope it falls back to, and the other gives way to it.
  type Scope = NoScopeGiven | LocalScope | JoiningScope(Parts) | YieldingScope

  // fraktor-added: the key `enabled` of an object.
  type Switch = Unwritten | On | Off

  // fraktor-added: a bound of an object.
  type OptionalBound = NoBound | Bound(int)

  // fraktor-added: the value of the key `resizer` or `optimal-size-exploring-resizer`.
  type Object = { held: bool, enabled: Switch, lower: OptionalBound, upper: OptionalBound }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:68-76
  type Deployment = {
    path: str, config: str -> str, resizer: Object, exploring: Object, router: Router, scope: Scope, dispatcher: Name,
    mailbox: Name,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:80-90
  type SelectedResizer = NoResizer | DefaultResizer | ExploringResizer | BothRefused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:270-292
  // `factorySeesEnabled` is the `resizer.enabled` that the router of a user is built from, and `keptEnabled` the one
  // that the deployment keeps.
  type Parsed = { resizer: SelectedResizer, factorySeesEnabled: bool, keptEnabled: Switch }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-733
  // What a spawn makes. `NoRouter` is a plain actor.
  type Created = { name: str, refused: bool, router: Router, dispatcher: Name, mailbox: Name }

  // fraktor-added: what `withFallback` of a router does with the fallback.
  type Verdict = TakeFallback | KeepOwn | FillUnset | FillStrategy | FillUnsetAndHash | TakeHash | Refuse

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  type Layered = { thrown: bool, router: Router }

  // fraktor-added: how the last call ended.
  type LastCall = NoCall | RouterReplaced | DeployLayered | LayeringThrown | SectionParsed | ActorSpawned

  // fraktor-added: the deployment of the props, how the last call ended, the props before the last `withDeploy`, the
  // deployment it gave, and what the last spawn and the last section made.
  type State = {
    props: Deployment, last: LastCall, before: Deployment, given: Deployment, created: Created, parsed: Parsed,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Props.scala:46
  pure val initial: State = {
    props: NO_DEPLOYMENT, last: NoCall, before: NO_DEPLOYMENT, given: NO_DEPLOYMENT,
    created: { name: "", refused: false, router: NO_ROUTER, dispatcher: Unset, mailbox: Unset },
    parsed: { resizer: NoResizer, factorySeesEnabled: false, keptEnabled: Unwritten },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:305-310
  pure def isPool(r: Router): bool = r.kind.in(Set(Pool, BalancingPool, HashingPool, FromConfig))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:94
  pure def verdict(preferred: Router, fallback: Router): Verdict = match preferred.kind {
    | NoRouter => TakeFallback
    | Pool => if (isPool(fallback)) FillUnset else KeepOwn
    | BalancingPool => if (isPool(fallback)) FillStrategy else KeepOwn
    | HashingPool =>
      if (fallback.kind == NoRouter) KeepOwn
      else if (fallback.kind == FromConfig) FillUnset
      else if (fallback.kind == HashingPool) FillUnsetAndHash
      else Refuse
    | HashingGroup =>
      if (fallback.kind == NoRouter or fallback.kind == FromConfig) KeepOwn
      else if (fallback.kind == HashingGroup) TakeHash
      else Refuse
    | FromConfig => KeepOwn
    | Group => KeepOwn
    | CustomRouter => KeepOwn
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:115-116
  pure def givenOr(preferred: Name, fallback: Name): Name = if (preferred == Unset) fallback else preferred

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:114-133
  pure def filled(preferred: Router, fallback: Router, resizer: bool): Router = {
    ...preferred,
    strategy: givenOr(preferred.strategy, fallback.strategy),
    resizer: if (resizer) givenOr(preferred.resizer, fallback.resizer) else preferred.resizer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:94
  pure def layeredRouter(how: Verdict, preferred: Router, fallback: Router): Router = match how {
    | Refuse => preferred
    | KeepOwn => preferred
    | TakeFallback => fallback
    | FillUnset => filled(preferred, fallback, true)
    | FillStrategy => filled(preferred, fallback, false)
    | FillUnsetAndHash => { ...filled(preferred, fallback, true), hashMapping: fallback.hashMapping }
    | TakeHash => { ...preferred, hashMapping: fallback.hashMapping }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  pure def routerWithFallback(preferred: Router, fallback: Router): Layered = {
    val how = verdict(preferred, fallback)
    { thrown: how == Refuse, router: layeredRouter(how, preferred, fallback) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:182-214
  // The deployment asks its scope, whatever the scope is.
  pure def scopeWithFallback(scope: Scope, other: Scope): Scope = match scope {
    | NoScopeGiven => other
    | LocalScope => LocalScope
    | YieldingScope => other
    | JoiningScope(own) => match other {
        | JoiningScope(theirs) => JoiningScope({ first: own.first or theirs.first, second: own.second or theirs.second })
        | NoScopeGiven => scope
        | LocalScope => scope
        | YieldingScope => scope
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  pure def configWithFallback(preferred: str -> str, fallback: str -> str): str -> str =
    preferred.keys().union(fallback.keys())
      .mapBy(k => if (preferred.keys().contains(k)) preferred.get(k) else fallback.get(k))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  // `Config.withFallback` merges two objects key by key. Otherwise the one that is held wins.
  pure def objectWithFallback(preferred: Object, fallback: Object): Object =
    if (preferred.held and fallback.held) {
      held: true,
      enabled: if (preferred.enabled == Unwritten) fallback.enabled else preferred.enabled,
      lower: if (preferred.lower == NoBound) fallback.lower else preferred.lower,
      upper: if (preferred.upper == NoBound) fallback.upper else preferred.upper,
    }
    else if (preferred.held) preferred
    else fallback

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:270-292
  // The section fills in `enabled = off`. Its router is built with `resizer.enabled = on` when the section as written
  // holds `resizer`.
  pure def parse(section: Deployment): Parsed = {
    val exploringOn = section.exploring.enabled == On
    {
      resizer: if (section.resizer.held and exploringOn) BothRefused
        else if (section.resizer.held) DefaultResizer
        else if (exploringOn) ExploringResizer
        else NoResizer,
      factorySeesEnabled: section.resizer.held,
      keptEnabled: if (section.resizer.enabled == Unwritten) Off else section.resizer.enabled,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  pure def configurationWithFallback(d: Deployment, other: Deployment): Deployment = {
    ...d,
    config: configWithFallback(d.config, other.config),
    resizer: objectWithFallback(d.resizer, other.resizer),
    exploring: objectWithFallback(d.exploring, other.exploring),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  pure def deployWithFallback(d: Deployment, other: Deployment): Deployment = {
    ...configurationWithFallback(d, other),
    router: routerWithFallback(d.router, other.router).router,
    scope: scopeWithFallback(d.scope, other.scope),
    dispatcher: givenOr(d.dispatcher, other.dispatcher),
    mailbox: givenOr(d.mailbox, other.mailbox),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:728-733
  pure def routed(p: Deployment, name: str, r: Layered): Created = {
    name: name, refused: r.thrown or r.router.kind == FromConfig, router: r.router, dispatcher: p.dispatcher,
    mailbox: p.mailbox,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-713
  pure def plain(p: Deployment, name: str, section: Deployment): Created = {
    name: name, refused: false, router: NO_ROUTER, dispatcher: givenOr(section.dispatcher, p.dispatcher),
    mailbox: givenOr(section.mailbox, p.mailbox),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-733
  pure def spawned(p: Deployment, name: str): Created = {
    val section = if (SECTIONS.keys().contains(name)) SECTIONS.get(name) else NO_DEPLOYMENT
    if (p.router.kind == NoRouter) plain(p, name, section)
    else routed(p, name, routerWithFallback(section.router, p.router))
  }

  // fraktor-added: what `bugSpawnCodeFirst` makes.
  pure def spawnedCodeFirst(p: Deployment): Created =
    routed(p, "config", routerWithFallback(p.router, SECTIONS.get("config").router))

  // fraktor-added: what `bugWithDeployEmptyOverrides` makes of the props.
  pure def emptyOverrides(p: Deployment): Deployment =
    { ...deployWithFallback(MAILBOX_DEPLOYMENT, p), dispatcher: MAILBOX_DEPLOYMENT.dispatcher }

  // fraktor-added: what `bugWithDeployWholeObject` makes of the props.
  pure def wholeObject(p: Deployment): Deployment =
    { ...deployWithFallback(LOWER_2_DEPLOYMENT, p), resizer: LOWER_2_DEPLOYMENT.resizer }

  // fraktor-added: what `bugWithDeployScopeNotAsked` makes of the props.
  pure def scopeNotAsked(p: Deployment): Deployment =
    { ...deployWithFallback(FIRST_PART_DEPLOYMENT, p), scope: FIRST_PART_DEPLOYMENT.scope }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  pure def mismatched(given: RouterKind, before: RouterKind): bool = and {
    given.in(Set(HashingPool, HashingGroup)),
    not(before.in(Set(NoRouter, FromConfig, given))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  pure def throwLeaves(given: Deployment, before: Deployment, now: Deployment): bool =
    now == before and mismatched(given.router.kind, before.router.kind)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:322-323
  pure def refusalIsDue(created: Created, had: RouterKind): bool = created.refused implies or {
    created.router.kind == FromConfig,
    created.name == "hashing" and not(had.in(Set(NoRouter, FromConfig, HashingPool))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:691-703
  pure def plainTakesTheSection(created: Created): bool =
    created.router.kind == NoRouter and created.name == "plain" implies
      created.dispatcher == Named("section-dispatcher")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  pure def layeringEnds(d: Deployment, before: Deployment): LastCall =
    if (routerWithFallback(d.router, before.router).thrown) LayeringThrown else DeployLayered

  // fraktor-added: the state after `withDeploy(d)`, whose props have `layered` when nothing is thrown.
  pure def afterLayering(s: State, d: Deployment, layered: Deployment): State = {
    props: if (layeringEnds(d, s.props) == LayeringThrown) s.props else layered,
    last: layeringEnds(d, s.props),
    before: s.props,
    given: d,
    created: s.created,
    parsed: s.parsed,
  }

  // fraktor-added: the state after the deployer has read a section.
  pure def afterParsing(s: State, name: str, parsed: Parsed): State =
    { ...s, last: SectionParsed, given: PARSED_SECTIONS.get(name), parsed: parsed }

  // fraktor-added: an object with these keys when the configuration holds it.
  pure def objectOf(held: bool, switch: Switch, lower: OptionalBound, upper: OptionalBound): Object =
    if (held) { held: true, enabled: switch, lower: lower, upper: upper } else NO_OBJECT

  // fraktor-added: an object that the props can have. One that is not held has no key.
  pure def objectInRange(o: Object): bool = and {
    not(o.held) implies o == NO_OBJECT,
    o.lower.in(BOUNDS),
    o.upper.in(BOUNDS),
  }

  // fraktor-added: a router that the props can have, of every kind and logic.
  pure def routerInRange(r: Router): bool = and {
    0 <= r.size and r.size <= MAX_SIZE,
    r.strategy.in(STRATEGIES),
    r.resizer.in(RESIZERS),
    r.routerDispatcher.in(ROUTER_DISPATCHERS),
    r.hashMapping.in(HASH_MAPPINGS),
  }

  // fraktor-added: a configuration that the props can have.
  pure def configInRange(config: str -> str): bool = and {
    config.keys().subseteq(CONFIG_KEYS),
    config.keys().forall(k => config.get(k).in(CONFIG_VALUES)),
  }

  // fraktor-added: a deployment that the props can have. A scope is in range by its type.
  pure def deploymentInRange(d: Deployment): bool = and {
    d.path.in(PATHS),
    configInRange(d.config),
    objectInRange(d.resizer),
    objectInRange(d.exploring),
    routerInRange(d.router),
    d.dispatcher.in(DISPATCHERS),
    d.mailbox.in(MAILBOXES),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:115-116
  // A name that the deployment gives wins, and one that it leaves unset stays the one of the props.
  pure def nameLayers(given: Name, before: Name, now: Name): bool = and {
    given != Unset implies now == given,
    given == Unset implies now == before,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  // Every key of the configuration of the deployment wins, and every other key stays the one of the props.
  pure def configLayers(given: str -> str, before: str -> str, now: str -> str): bool = and {
    now.keys() == given.keys().union(before.keys()),
    given.keys().forall(k => now.get(k) == given.get(k)),
    before.keys().forall(k => given.keys().contains(k) or now.get(k) == before.get(k)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  // A bound that the deployment writes wins, and one that it leaves out stays the one of the props.
  pure def boundLayers(given: OptionalBound, before: OptionalBound, now: OptionalBound): bool = and {
    given != NoBound implies now == given,
    given == NoBound implies now == before,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  // An object is held when either configuration holds it, and is layered key by key.
  pure def objectLayers(given: Object, before: Object, now: Object): bool = and {
    now.held == (given.held or before.held),
    given.enabled != Unwritten implies now.enabled == given.enabled,
    given.enabled == Unwritten implies now.enabled == before.enabled,
    boundLayers(given.lower, before.lower, now.lower),
    boundLayers(given.upper, before.upper, now.upper),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  pure def configurationLayers(given: Deployment, before: Deployment, now: Deployment): bool = and {
    configLayers(given.config, before.config, now.config),
    objectLayers(given.resizer, before.resizer, now.resizer),
    objectLayers(given.exploring, before.exploring, now.exploring),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  pure def settingsLayer(given: Deployment, before: Deployment, now: Deployment): bool = and {
    now.path == given.path,
    nameLayers(given.dispatcher, before.dispatcher, now.dispatcher),
    nameLayers(given.mailbox, before.mailbox, now.mailbox),
    configurationLayers(given, before, now),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:173-218
  pure def scopeDecides(given: Scope, before: Scope, now: Scope): bool = match given {
    | NoScopeGiven => now == before
    | YieldingScope => now == before
    | LocalScope => now == LocalScope
    | JoiningScope(own) => match now {
        | JoiningScope(joined) => and {
            own.first implies joined.first,
            own.second implies joined.second,
            match before {
              | JoiningScope(had) => and {
                  joined.first iff (own.first or had.first),
                  joined.second iff (own.second or had.second),
                }
              | _ => joined == own
            },
          }
        | _ => false
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:114-133
  pure def poolLayers(given: Router, before: Router, now: Router): bool = now == {
    ...given,
    strategy: if (given.strategy == Unset and isPool(before)) before.strategy else given.strategy,
    resizer: if (given.resizer == Unset and isPool(before) and given.kind != BalancingPool) before.resizer
      else given.resizer,
    hashMapping: if (given.kind == HashingPool and before.kind == HashingPool) before.hashMapping else given.hashMapping,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:94
  pure def routerLayers(given: Router, before: Router, now: Router): bool = and {
    given.kind == NoRouter implies now == before,
    given.kind.in(Set(FromConfig, Group, CustomRouter)) implies now == given,
    given.kind == HashingGroup implies
      now == { ...given, hashMapping: if (before.kind == HashingGroup) before.hashMapping else given.hashMapping },
    given.kind.in(Set(Pool, BalancingPool, HashingPool)) implies poolLayers(given, before, now),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:167-173
  pure def takenFrom(section: Router, created: Router): bool = and {
    created.kind == section.kind,
    created.logic == section.logic,
    created.size == section.size,
    created.usePoolDispatcher == section.usePoolDispatcher,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:167-173
  pure def sectionWins(created: Created): bool = and {
    not(created.refused),
    created.router.kind != NoRouter,
    created.name.in(Set("config", "hashing")),
  } implies takenFrom(SECTIONS.get(created.name).router, created.router)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:80-90
  pure def selects(held: bool, exploring: bool, selected: SelectedResizer): bool = and {
    (selected == BothRefused) iff (held and exploring),
    (selected == DefaultResizer) iff (held and not(exploring)),
    (selected == ExploringResizer) iff (not(held) and exploring),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:270-292
  pure def parsedFrom(resizer: Object, exploring: Object, parsed: Parsed): bool = and {
    parsed.factorySeesEnabled iff resizer.held,
    parsed.keptEnabled == (if (resizer.enabled == Unwritten) Off else resizer.enabled),
    selects(resizer.held, exploring.enabled == On, parsed.resizer),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Props.scala:46
  // The first state of a replay.
  action start: bool = state' = initial

  // fraktor-added: props with the deployment `d`, before any call.
  action startWith(d: Deployment): bool = state' = { ...initial, props: d }

  // fraktor-added: props with these resizers, and any other setting in range.
  action withResizers(resizer: Object, exploring: Object): bool = {
    nondet path = PATHS.oneOf()
    nondet written = CONFIG_KEYS.powerset().oneOf()
    nondet values = CONFIG_KEYS.setOfMaps(CONFIG_VALUES).oneOf()
    nondet kind = ROUTER_KINDS.oneOf()
    nondet logic = LOGICS.oneOf()
    nondet poolSize = 0.to(MAX_SIZE).oneOf()
    nondet strategy = STRATEGIES.oneOf()
    nondet routerResizer = RESIZERS.oneOf()
    nondet routerDispatcher = ROUTER_DISPATCHERS.oneOf()
    nondet usePoolDispatcher = Bool.oneOf()
    nondet hashMapping = HASH_MAPPINGS.oneOf()
    nondet scope = SCOPES.oneOf()
    nondet dispatcher = DISPATCHERS.oneOf()
    nondet mailbox = MAILBOXES.oneOf()
    startWith({
      path: path,
      config: written.mapBy(k => values.get(k)),
      resizer: resizer,
      exploring: exploring,
      router: {
        kind: kind, logic: logic, size: poolSize, strategy: strategy, resizer: routerResizer,
        routerDispatcher: routerDispatcher, usePoolDispatcher: usePoolDispatcher, hashMapping: hashMapping,
      },
      scope: scope,
      dispatcher: dispatcher,
      mailbox: mailbox,
    })
  }

  // fraktor-added: props with any deployment in range, reachable or not.
  action anywhere: bool = {
    nondet resizerHeld = Bool.oneOf()
    nondet resizerEnabled = SWITCHES.oneOf()
    nondet resizerLower = BOUNDS.oneOf()
    nondet resizerUpper = BOUNDS.oneOf()
    nondet exploringHeld = Bool.oneOf()
    nondet exploringEnabled = SWITCHES.oneOf()
    nondet exploringLower = BOUNDS.oneOf()
    nondet exploringUpper = BOUNDS.oneOf()
    withResizers(
      objectOf(resizerHeld, resizerEnabled, resizerLower, resizerUpper),
      objectOf(exploringHeld, exploringEnabled, exploringLower, exploringUpper)
    )
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Props.scala:198
  action withRouter(r: Router): bool = state' = { ...state, props: { ...state.props, router: r }, last: RouterReplaced }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Props.scala:203
  action withDeploy(d: Deployment): bool = state' = afterLayering(state, d, deployWithFallback(d, state.props))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:668-760
  action spawnAt(name: str): bool = state' = { ...state, last: ActorSpawned, created: spawned(state.props, name) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:270-276
  action parseSection(name: str): bool = state' = afterParsing(state, name, parse(PARSED_SECTIONS.get(name)))

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    nondet section = oneOf(PARSED_SECTIONS.keys())
    parseSection(section),
    nondet router = oneOf(ROUTERS)
    withRouter(router),
    nondet deploy = oneOf(DEPLOYMENTS)
    withDeploy(deploy),
    nondet name = oneOf(NAMES)
    spawnAt(name),
  }

  // fraktor-added: negative control, the router of the code wins over the section of `/config` at the spawn.
  action bugSpawnCodeFirst: bool = all {
    state.props.router == ROUND_ROBIN_12,
    state' = { ...state, last: ActorSpawned, created: spawnedCodeFirst(state.props) },
  }

  // fraktor-added: negative control, a deployment without a dispatcher empties the one of the props.
  action bugWithDeployEmptyOverrides: bool = all {
    state.props.dispatcher != Unset,
    state' = afterLayering(state, MAILBOX_DEPLOYMENT, emptyOverrides(state.props)),
  }

  // fraktor-added: negative control, the `resizer` of the deployment is taken whole, and the upper bound of the props is
  // lost.
  action bugWithDeployWholeObject: bool = all {
    state.props.resizer.upper != NoBound,
    state' = afterLayering(state, LOWER_2_DEPLOYMENT, wholeObject(state.props)),
  }

  // fraktor-added: negative control, a given scope is kept as it is, and is not asked for its fallback.
  action bugWithDeployScopeNotAsked: bool = all {
    state.props.scope == SECOND_PART_DEPLOYMENT.scope,
    state' = afterLayering(state, FIRST_PART_DEPLOYMENT, scopeNotAsked(state.props)),
  }

  // fraktor-added: negative control, the router of a user is built from the section that the deployment keeps.
  action bugParseFromKeptSection: bool = state' = afterParsing(state, "partialResizer",
    { ...parse(PARSED_SECTIONS.get("partialResizer")), factorySeesEnabled: false })

  // fraktor-added: negative control, a section that enables both resizers gets the default one.
  action bugParseTakesDefaultOfBoth: bool = state' = afterParsing(state, "both",
    { ...parse(PARSED_SECTIONS.get("both")), resizer: DefaultResizer })

  // fraktor-added: the walks of `bugSpawnCodeFirst`.
  action bugStepCodeBeatsSection: bool = any {
    nondet deploy = Set(ROUND_ROBIN_DEPLOYMENT).oneOf()
    withDeploy(deploy),
    bugSpawnCodeFirst,
  }

  // fraktor-added: the walks of `bugWithDeployEmptyOverrides`.
  action bugStepEmptyNameOverrides: bool = any {
    nondet deploy = Set(DISPATCHER_DEPLOYMENT).oneOf()
    withDeploy(deploy),
    bugWithDeployEmptyOverrides,
  }

  // fraktor-added: the walks of `bugWithDeployWholeObject`.
  action bugStepNestedWhole: bool = any {
    nondet deploy = Set(UPPER_9_DEPLOYMENT).oneOf()
    withDeploy(deploy),
    bugWithDeployWholeObject,
  }

  // fraktor-added: the walks of `bugWithDeployScopeNotAsked`.
  action bugStepScopeNotAsked: bool = any {
    nondet deploy = Set(SECOND_PART_DEPLOYMENT).oneOf()
    withDeploy(deploy),
    bugWithDeployScopeNotAsked,
  }

  // fraktor-added: the walks of `bugParseFromKeptSection`.
  action bugStepFactorySeesKept: bool = any {
    nondet section = Set("none").oneOf()
    parseSection(section),
    bugParseFromKeptSection,
  }

  // fraktor-added: the walks of `bugParseTakesDefaultOfBoth`.
  action bugStepBothEnabledNotRefused: bool = any {
    nondet section = Set("none").oneOf()
    parseSection(section),
    bugParseTakesDefaultOfBoth,
  }

  // fraktor-added: how the last call ended.
  val lastCall: LastCall = state.last

  // fraktor-added: the deployment of the props.
  val propsNow: Deployment = state.props

  // fraktor-added: the deployment of the props before the last `withDeploy`.
  val propsBefore: Deployment = state.before

  // fraktor-added: the deployment or the section that the last call was given.
  val lastGiven: Deployment = state.given

  // fraktor-added: what the last spawn made.
  val lastCreated: Created = state.created

  // fraktor-added: what the deployer made of the last section.
  val lastParsed: Parsed = state.parsed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  // The path is the one of the deployment. A key, a dispatcher or a mailbox that the deployment gives wins, and one that
  // it leaves unset stays the one of the props.
  val givenSettingsWin: bool =
    lastCall == DeployLayered implies settingsLayer(lastGiven, propsBefore, propsNow)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:173-218
  // The deployment that gives a scope decides, by what its scope makes of the other one.
  val givenScopeDecides: bool =
    lastCall == DeployLayered implies scopeDecides(lastGiven.scope, propsBefore.scope, propsNow.scope)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:114-133
  // `NoRouter` keeps the router of the props. `FromConfig`, a group and the router of a user replace it. A pool keeps its
  // own logic, size and dispatchers, and takes an unset strategy, and an unset resizer unless it is a balancing pool. The
  // consistent-hashing kinds take the hash mapping of their own kind.
  val givenRouterLayers: bool =
    lastCall == DeployLayered implies routerLayers(lastGiven.router, propsBefore.router, propsNow.router)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  // A consistent-hashing router over a router of another kind throws, and the props stay as they were.
  val mismatchedHashingThrows: bool =
    lastCall == LayeringThrown implies throwLeaves(lastGiven, propsBefore, propsNow)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:167-173
  // The router of the section wins at the spawn. The one of the props fills only what the section leaves unset.
  val sectionRouterWins: bool = lastCall == ActorSpawned implies sectionWins(lastCreated)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:322-323
  // A router is refused when `FromConfig` is left, or when a consistent-hashing section meets another kind.
  val refusalHasACause: bool =
    lastCall == ActorSpawned implies refusalIsDue(lastCreated, propsNow.router.kind)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:691-703
  // A plain actor takes the dispatcher that the section names.
  val sectionNamesWin: bool = lastCall == ActorSpawned implies plainTakesTheSection(lastCreated)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:80-90
  // A section that holds `resizer` enables it, even with `enabled = off`, and the router of a user is built from the same.
  // The deployment keeps the `enabled` of the section. Both resizers together are refused.
  val resizerSelection: bool =
    lastCall == SectionParsed implies parsedFrom(lastGiven.resizer, lastGiven.exploring, lastParsed)

  // fraktor-added: every deployment that a call leaves in the props is one that `anywhere` chooses, so one step covers
  // walks of any length.
  val propsStayInRange: bool = deploymentInRange(propsNow)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  val invariant: bool = and {
    givenSettingsWin, givenScopeDecides, givenRouterLayers, mismatchedHashingThrows, sectionRouterWins, refusalHasACause,
    sectionNamesWin, resizerSelection, propsStayInRange,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:159-165
  run overridableInExplicitDeploymentTest = start.then(withRouter(FROM_CONFIG)).then(withDeploy(ROUND_ROBIN_DEPLOYMENT))
    .then(spawnAt("someOther"))
    .expect(invariant and not(lastCreated.refused) and lastCreated.router == ROUND_ROBIN_12)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:167-173
  run overridableInConfigEvenWithExplicitDeploymentTest = start.then(withRouter(FROM_CONFIG))
    .then(withDeploy(ROUND_ROBIN_DEPLOYMENT)).then(spawnAt("config"))
    .expect(invariant and not(lastCreated.refused) and lastCreated.router == RANDOM_4)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:114-133
  run givenPoolFillsUnsetFromPropsPoolTest = start.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy(OWN_POOL_DEPLOYMENT))
    .expect(invariant
      and propsNow.router == { ...OWN_POOL, strategy: Named("stop"), resizer: Named("default-resizer") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:175-179
  // `FromConfig` replaces the pool of the props. Without a section it is refused, and a pool of a section takes its
  // strategy and its resizer.
  run givenFromConfigReplacesPoolTest = start.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy(FROM_CONFIG_DEPLOYMENT)).then(spawnAt("someOther"))
    .expect(invariant and lastCreated.refused)
    .then(spawnAt("config"))
    .expect(invariant and propsNow.router == CONFIGURED_FROM_CONFIG
      and lastCreated.router == { ...RANDOM_4, strategy: Named("restart"), resizer: Named("code-resizer") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:94
  run givenGroupAndCustomReplaceTest = start.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy(GROUP_DEPLOYMENT)).then(withDeploy(CUSTOM_DEPLOYMENT))
    .then(spawnAt("someOther"))
    .expect(invariant and propsNow.router == CUSTOM and lastCreated.router == CUSTOM)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:373
  run noRouterKeepsPropsRouterTest = start.then(withRouter(STRATEGIC_POOL)).then(withDeploy(DISPATCHER_DEPLOYMENT))
    .then(spawnAt("config"))
    .expect(invariant and propsNow.router == STRATEGIC_POOL
      and lastCreated.router == { ...RANDOM_4, strategy: Named("stop"), resizer: Named("default-resizer") }
      and lastCreated.dispatcher == Named("deploy-dispatcher"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:115-116
  run consecutiveNamesTest = start.then(withDeploy(DISPATCHER_DEPLOYMENT)).then(withDeploy(MAILBOX_DEPLOYMENT))
    .then(withDeploy(NO_DEPLOYMENT)).then(withDeploy(OTHER_DISPATCHER_DEPLOYMENT))
    .expect(invariant and propsNow.dispatcher == Named("other-dispatcher")
      and propsNow.mailbox == Named("deploy-mailbox"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  run pathScopeAndConfigTest = start.then(withDeploy(LOCAL_DEPLOYMENT))
    .then(withDeploy({ ...NO_DEPLOYMENT, config: Map("b" -> "later", "c" -> "later") }))
    .expect(invariant and propsNow.path == "" and propsNow.scope == LocalScope
      and propsNow.config == Map("a" -> "deploy", "b" -> "later", "c" -> "later"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:203
  run localScopeKeepsItselfTest = start.then(withDeploy(FIRST_PART_DEPLOYMENT)).then(withDeploy(LOCAL_DEPLOYMENT))
    .expect(invariant and propsNow.scope == LocalScope)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:182
  // A deployment asks the scope of a user for the scope to use, over another one of its kind and over any other.
  run userScopeDecidesTest = start.then(withDeploy(FIRST_PART_DEPLOYMENT)).then(withDeploy(SECOND_PART_DEPLOYMENT))
    .expect(invariant and propsNow.scope == JoiningScope({ first: true, second: true }))
    .then(withDeploy(YIELDING_DEPLOYMENT))
    .expect(invariant and propsNow.scope == JoiningScope({ first: true, second: true }))
    .then(withDeploy(LOCAL_DEPLOYMENT)).then(withDeploy(FIRST_PART_DEPLOYMENT))
    .expect(invariant and propsNow.scope == JoiningScope({ first: true, second: false }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:182
  // A scope may also answer with the unset one.
  run yieldingScopeOverNoScopeTest = start.then(withDeploy(YIELDING_DEPLOYMENT))
    .expect(invariant and propsNow.scope == NoScopeGiven)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:691-703
  run sectionNamesWinForPlainActorTest = start.then(withDeploy(DISPATCHER_DEPLOYMENT))
    .then(withDeploy(MAILBOX_DEPLOYMENT)).then(spawnAt("plain"))
    .expect(invariant and lastCreated.router == NO_ROUTER and lastCreated.dispatcher == Named("section-dispatcher")
      and lastCreated.mailbox == Named("deploy-mailbox"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:151-165
  run givenBalancingPoolTakesOnlyTheStrategyTest = start.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy(BALANCING_DEPLOYMENT))
    .expect(invariant and propsNow.router == { ...BALANCING, strategy: Named("stop") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  run givenHashingPoolTakesTheHashMappingTest = start.then(withRouter(HASHING_POOL))
    .then(withDeploy(HASHING_POOL_DEPLOYMENT))
    .expect(invariant and propsNow.router == HASHING_POOL)
    .then(withRouter(STRATEGIC_POOL))
    .then(withDeploy(HASHING_POOL_DEPLOYMENT))
    .expect(invariant and lastCall == LayeringThrown and propsNow.router == STRATEGIC_POOL)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:427-431
  run givenHashingGroupAndSectionHashingPoolTest = start.then(withRouter(HASHING_GROUP))
    .then(withDeploy(HASHING_GROUP_DEPLOYMENT))
    .expect(invariant and propsNow.router == HASHING_GROUP)
    .then(spawnAt("hashing"))
    .expect(invariant and lastCreated.refused)
    .then(withRouter(HASHING_POOL)).then(spawnAt("hashing"))
    .expect(invariant and not(lastCreated.refused)
      and lastCreated.router == { ...SECTION_HASHING_POOL, hashMapping: Named("code-mapping") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  run sectionHashingPoolRefusesAPoolTest = start.then(withRouter(ROUND_ROBIN_12)).then(spawnAt("hashing"))
    .expect(invariant and lastCreated.refused)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  run resizerObjectsLayerKeyByKeyTest = start.then(withDeploy(UPPER_9_DEPLOYMENT)).then(withDeploy(LOWER_2_DEPLOYMENT))
    .expect(invariant and propsNow.resizer == { ...HELD_OBJECT, lower: Bound(2), upper: Bound(9) })
    .then(withDeploy(LOWER_2_UPPER_10_DEPLOYMENT))
    .expect(invariant and propsNow.resizer == { ...HELD_OBJECT, lower: Bound(2), upper: Bound(10) })

  // fraktor-added: a bound that is written as 0 is held.
  run explicitZeroIsHeldTest = start.then(withDeploy(LOWER_2_UPPER_10_DEPLOYMENT)).then(withDeploy(LOWER_0_DEPLOYMENT))
    .expect(invariant and propsNow.resizer.lower == Bound(0) and propsNow.resizer.upper == Bound(10))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  run exploringObjectsLayerKeyByKeyTest = start.then(withDeploy(EXPLORING_UPPER_9_DEPLOYMENT))
    .then(withDeploy(EXPLORING_ON_LOWER_2_DEPLOYMENT))
    .expect(invariant and propsNow.exploring == { held: true, enabled: On, lower: Bound(2), upper: Bound(9) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:80-90
  run resizerSelectionTest = start.then(parseSection("none"))
    .expect(invariant and lastParsed.resizer == NoResizer)
    .then(parseSection("partialResizer")).expect(invariant and lastParsed.resizer == DefaultResizer)
    .then(parseSection("resizerOff")).expect(invariant and lastParsed.resizer == DefaultResizer)
    .then(parseSection("exploringOn")).expect(invariant and lastParsed.resizer == ExploringResizer)
    .then(parseSection("exploringOff")).expect(invariant and lastParsed.resizer == NoResizer)
    .then(parseSection("both")).expect(invariant and lastParsed.resizer == BothRefused)

  // fraktor-added: the negative control breaks the rule of the section.
  run bugCodeBeatsSectionTest = start.then(withRouter(FROM_CONFIG)).then(withDeploy(ROUND_ROBIN_DEPLOYMENT))
    .then(bugSpawnCodeFirst).expect(not(sectionRouterWins) and lastCreated.router == ROUND_ROBIN_12)

  // fraktor-added: the negative control breaks the rule of the given settings.
  run bugEmptyNameOverridesTest = start.then(withDeploy(DISPATCHER_DEPLOYMENT)).then(bugWithDeployEmptyOverrides)
    .expect(not(givenSettingsWin) and propsNow.dispatcher == Unset)

  // fraktor-added: the negative control breaks the rule of the given settings.
  run bugWholeObjectTest = start.then(withDeploy(UPPER_9_DEPLOYMENT)).then(bugWithDeployWholeObject)
    .expect(not(givenSettingsWin) and propsNow.resizer.upper == NoBound)

  // fraktor-added: the negative control breaks the rule of the scopes.
  run bugScopeNotAskedTest = start.then(withDeploy(SECOND_PART_DEPLOYMENT)).then(bugWithDeployScopeNotAsked)
    .expect(not(givenScopeDecides) and propsNow.scope == FIRST_PART_DEPLOYMENT.scope)

  // fraktor-added: the negative control breaks the choice of the resizer.
  run bugFactorySeesKeptSectionTest = start.then(bugParseFromKeptSection)
    .expect(not(resizerSelection) and not(lastParsed.factorySeesEnabled))

  // fraktor-added: the negative control breaks the choice of the resizer.
  run bugBothEnabledNotRefusedTest = start.then(bugParseTakesDefaultOfBoth)
    .expect(not(resizerSelection) and lastParsed.resizer == DefaultResizer)
}
