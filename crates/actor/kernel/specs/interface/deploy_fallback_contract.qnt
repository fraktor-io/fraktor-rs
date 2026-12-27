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

  // fraktor-added: the deployments that `withDeploy` is given.
  pure val DEPLOYMENTS: Set[Deployment] = Set(
    NO_DEPLOYMENT, ROUND_ROBIN_DEPLOYMENT, { ...NO_DEPLOYMENT, router: OWN_POOL }, { ...NO_DEPLOYMENT, router: BALANCING },
    { ...NO_DEPLOYMENT, router: { ...HASHING_POOL, hashMapping: Unset } },
    { ...NO_DEPLOYMENT, router: { ...HASHING_GROUP, hashMapping: Unset } },
    { ...NO_DEPLOYMENT, router: CONFIGURED_FROM_CONFIG }, { ...NO_DEPLOYMENT, router: GROUP },
    { ...NO_DEPLOYMENT, router: CUSTOM }, DISPATCHER_DEPLOYMENT, OTHER_DISPATCHER_DEPLOYMENT, MAILBOX_DEPLOYMENT,
    LOCAL_DEPLOYMENT, FIRST_PART_DEPLOYMENT, SECOND_PART_DEPLOYMENT, YIELDING_DEPLOYMENT, UPPER_9_DEPLOYMENT,
    LOWER_2_DEPLOYMENT, LOWER_0_DEPLOYMENT, LOWER_2_UPPER_10_DEPLOYMENT, EXPLORING_UPPER_9_DEPLOYMENT,
    EXPLORING_ON_LOWER_2_DEPLOYMENT,
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:285-292
  // Sections as written that the deployer parses.
  pure val PARSED_SECTIONS: str -> Deployment = Map(
    "none" -> NO_DEPLOYMENT,
    "partialResizer" -> LOWER_2_DEPLOYMENT,
    "resizerOff" -> { ...NO_DEPLOYMENT, resizer: { ...HELD_OBJECT, enabled: Off } },
    "exploringOn" -> { ...NO_DEPLOYMENT, exploring: { ...HELD_OBJECT, enabled: On } },
    "exploringOff" -> { ...NO_DEPLOYMENT, exploring: { ...HELD_OBJECT, enabled: Off } },
    "both" -> { ...LOWER_2_DEPLOYMENT, exploring: { ...HELD_OBJECT, enabled: On } },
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  pure def routerWithFallback(preferred: Router, fallback: Router): Layered = match verdict(preferred, fallback) {
    | Refuse => { thrown: true, router: preferred }
    | TakeFallback => { thrown: false, router: fallback }
    | KeepOwn => { thrown: false, router: preferred }
    | FillUnset => { thrown: false, router: filled(preferred, fallback, true) }
    | FillStrategy => { thrown: false, router: filled(preferred, fallback, false) }
    | FillUnsetAndHash =>
      { thrown: false, router: { ...filled(preferred, fallback, true), hashMapping: fallback.hashMapping } }
    | TakeHash => { thrown: false, router: { ...preferred, hashMapping: fallback.hashMapping } }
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  pure def deployWithFallback(d: Deployment, other: Deployment): Deployment = {
    path: d.path,
    config: configWithFallback(d.config, other.config),
    resizer: objectWithFallback(d.resizer, other.resizer),
    exploring: objectWithFallback(d.exploring, other.exploring),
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-733
  pure def spawned(p: Deployment, name: str): Created = {
    val section = if (SECTIONS.keys().contains(name)) SECTIONS.get(name) else NO_DEPLOYMENT
    if (p.router.kind == NoRouter) {
      name: name, refused: false, router: NO_ROUTER, dispatcher: givenOr(section.dispatcher, p.dispatcher),
      mailbox: givenOr(section.mailbox, p.mailbox),
    }
    else routed(p, name, routerWithFallback(section.router, p.router))
  }

  // fraktor-added: the props after `withDeploy(d)`, with `layered` as their deployment when nothing is thrown.
  pure def afterLayering(s: State, d: Deployment, layered: Deployment): State =
    if (routerWithFallback(d.router, s.props.router).thrown) { ...s, last: LayeringThrown, before: s.props, given: d }
    else { ...s, props: layered, last: DeployLayered, before: s.props, given: d }

  // fraktor-added: the state after the deployer has read a section.
  pure def afterParsing(s: State, name: str, parsed: Parsed): State =
    { ...s, last: SectionParsed, given: PARSED_SECTIONS.get(name), parsed: parsed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Props.scala:46
  action init: bool = state' = initial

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
    state' = {
      ...state, last: ActorSpawned,
      created: routed(state.props, "config", routerWithFallback(state.props.router, SECTIONS.get("config").router)),
    },
  }

  // fraktor-added: negative control, a deployment without a dispatcher empties the one of the props.
  action bugWithDeployEmptyOverrides: bool = all {
    state.props.dispatcher != Unset,
    state' = afterLayering(state, MAILBOX_DEPLOYMENT,
      { ...deployWithFallback(MAILBOX_DEPLOYMENT, state.props), dispatcher: MAILBOX_DEPLOYMENT.dispatcher }),
  }

  // fraktor-added: negative control, the `resizer` of the deployment is taken whole, and the upper bound of the props is
  // lost.
  action bugWithDeployWholeObject: bool = all {
    state.props.resizer.upper != NoBound,
    state' = afterLayering(state, LOWER_2_DEPLOYMENT,
      { ...deployWithFallback(LOWER_2_DEPLOYMENT, state.props), resizer: LOWER_2_DEPLOYMENT.resizer }),
  }

  // fraktor-added: negative control, a given scope is kept as it is, and is not asked for its fallback.
  action bugWithDeployScopeNotAsked: bool = all {
    state.props.scope == SECOND_PART_DEPLOYMENT.scope,
    state' = afterLayering(state, FIRST_PART_DEPLOYMENT,
      { ...deployWithFallback(FIRST_PART_DEPLOYMENT, state.props), scope: FIRST_PART_DEPLOYMENT.scope }),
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  // The path is the one of the deployment. A key, a dispatcher or a mailbox that the deployment gives wins, and one that
  // it leaves unset stays the one of the props.
  val givenSettingsWin: bool = state.last == DeployLayered implies and {
    state.props.path == state.given.path,
    state.given.config.keys().forall(k => state.props.config.get(k) == state.given.config.get(k)),
    state.before.config.keys().forall(k => or {
      state.given.config.keys().contains(k),
      state.props.config.get(k) == state.before.config.get(k),
    }),
    state.props.dispatcher
      == (if (state.given.dispatcher != Unset) state.given.dispatcher else state.before.dispatcher),
    state.props.mailbox == (if (state.given.mailbox != Unset) state.given.mailbox else state.before.mailbox),
    state.props.resizer.held == (state.given.resizer.held or state.before.resizer.held),
    state.given.resizer.lower != NoBound implies state.props.resizer.lower == state.given.resizer.lower,
    state.given.resizer.lower == NoBound implies state.props.resizer.lower == state.before.resizer.lower,
    state.given.resizer.upper != NoBound implies state.props.resizer.upper == state.given.resizer.upper,
    state.given.resizer.upper == NoBound implies state.props.resizer.upper == state.before.resizer.upper,
    state.props.exploring.held == (state.given.exploring.held or state.before.exploring.held),
    state.given.exploring.lower != NoBound implies state.props.exploring.lower == state.given.exploring.lower,
    state.given.exploring.upper == NoBound implies state.props.exploring.upper == state.before.exploring.upper,
    state.given.exploring.enabled != Unwritten implies
      state.props.exploring.enabled == state.given.exploring.enabled,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:173-218
  // The deployment that gives a scope decides, by what its scope makes of the other one.
  val givenScopeDecides: bool = state.last == DeployLayered implies match state.given.scope {
    | NoScopeGiven => state.props.scope == state.before.scope
    | YieldingScope => state.props.scope == state.before.scope
    | LocalScope => state.props.scope == LocalScope
    | JoiningScope(given) => match state.props.scope {
        | JoiningScope(joined) => and {
            given.first implies joined.first,
            given.second implies joined.second,
            match state.before.scope {
              | JoiningScope(had) => and {
                  joined.first iff (given.first or had.first),
                  joined.second iff (given.second or had.second),
                }
              | _ => joined == given
            },
          }
        | _ => false
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:114-133
  // `NoRouter` keeps the router of the props. `FromConfig`, a group and the router of a user replace it. A pool keeps its
  // own logic, size and dispatchers, and takes an unset strategy, and an unset resizer unless it is a balancing pool. The
  // consistent-hashing kinds take the hash mapping of their own kind.
  val givenRouterLayers: bool = state.last == DeployLayered implies {
    val given = state.given.router
    val before = state.before.router
    val now = state.props.router
    and {
      given.kind == NoRouter implies now == before,
      given.kind.in(Set(FromConfig, Group, CustomRouter)) implies now == given,
      given.kind == HashingGroup implies
        now == { ...given, hashMapping: if (before.kind == HashingGroup) before.hashMapping else given.hashMapping },
      given.kind.in(Set(Pool, BalancingPool, HashingPool)) implies now == {
        ...given,
        strategy: if (given.strategy == Unset and isPool(before)) before.strategy else given.strategy,
        resizer: if (given.resizer == Unset and isPool(before) and given.kind != BalancingPool) before.resizer
          else given.resizer,
        hashMapping: if (given.kind == HashingPool and before.kind == HashingPool) before.hashMapping
          else given.hashMapping,
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  // A consistent-hashing router over a router of another kind throws, and the props stay as they were.
  val mismatchedHashingThrows: bool = state.last == LayeringThrown implies and {
    state.props == state.before,
    state.given.router.kind.in(Set(HashingPool, HashingGroup)),
    not(state.before.router.kind.in(Set(NoRouter, FromConfig, state.given.router.kind))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:167-173
  // The router of the section wins at the spawn. The one of the props fills only what the section leaves unset.
  val sectionRouterWins: bool = and {
    state.last == ActorSpawned,
    not(state.created.refused),
    state.created.router.kind != NoRouter,
    state.created.name.in(Set("config", "hashing")),
  } implies {
    val section = SECTIONS.get(state.created.name).router
    and {
      state.created.router.kind == section.kind,
      state.created.router.logic == section.logic,
      state.created.router.size == section.size,
      state.created.router.usePoolDispatcher == section.usePoolDispatcher,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:322-323
  // A router is refused when `FromConfig` is left, or when a consistent-hashing section meets another kind.
  val refusalHasACause: bool = (state.last == ActorSpawned and state.created.refused) implies or {
    state.created.router.kind == FromConfig,
    and {
      state.created.name == "hashing",
      not(state.props.router.kind.in(Set(NoRouter, FromConfig, HashingPool))),
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:691-703
  // A plain actor takes the dispatcher that the section names.
  val sectionNamesWin: bool = and {
    state.last == ActorSpawned,
    state.created.router.kind == NoRouter,
    state.created.name == "plain",
  } implies state.created.dispatcher == Named("section-dispatcher")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:80-90
  // A section that holds `resizer` enables it, even with `enabled = off`, and the router of a user is built from the same.
  // The deployment keeps the `enabled` of the section. Both resizers together are refused.
  val resizerSelection: bool = state.last == SectionParsed implies {
    val held = state.given.resizer.held
    val exploring = state.given.exploring.enabled == On
    and {
      state.parsed.factorySeesEnabled iff held,
      state.parsed.keptEnabled == (if (state.given.resizer.enabled == Unwritten) Off else state.given.resizer.enabled),
      (state.parsed.resizer == BothRefused) iff (held and exploring),
      (state.parsed.resizer == DefaultResizer) iff (held and not(exploring)),
      (state.parsed.resizer == ExploringResizer) iff (not(held) and exploring),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  val invariant: bool = and {
    givenSettingsWin, givenScopeDecides, givenRouterLayers, mismatchedHashingThrows, sectionRouterWins, refusalHasACause,
    sectionNamesWin, resizerSelection,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:159-165
  run overridableInExplicitDeploymentTest = init.then(withRouter(FROM_CONFIG)).then(withDeploy(ROUND_ROBIN_DEPLOYMENT))
    .then(spawnAt("someOther"))
    .expect(invariant and not(state.created.refused) and state.created.router == ROUND_ROBIN_12)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:167-173
  run overridableInConfigEvenWithExplicitDeploymentTest = init.then(withRouter(FROM_CONFIG))
    .then(withDeploy(ROUND_ROBIN_DEPLOYMENT)).then(spawnAt("config"))
    .expect(invariant and not(state.created.refused) and state.created.router == RANDOM_4)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:114-133
  run givenPoolFillsUnsetFromPropsPoolTest = init.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy({ ...NO_DEPLOYMENT, router: OWN_POOL }))
    .expect(invariant
      and state.props.router == { ...OWN_POOL, strategy: Named("stop"), resizer: Named("default-resizer") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/routing/ConfiguredLocalRoutingSpec.scala:175-179
  // `FromConfig` replaces the pool of the props. Without a section it is refused, and a pool of a section takes its
  // strategy and its resizer.
  run givenFromConfigReplacesPoolTest = init.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy({ ...NO_DEPLOYMENT, router: CONFIGURED_FROM_CONFIG })).then(spawnAt("someOther"))
    .expect(invariant and state.created.refused)
    .then(spawnAt("config"))
    .expect(invariant and state.props.router == CONFIGURED_FROM_CONFIG
      and state.created.router == { ...RANDOM_4, strategy: Named("restart"), resizer: Named("code-resizer") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:94
  run givenGroupAndCustomReplaceTest = init.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy({ ...NO_DEPLOYMENT, router: GROUP })).then(withDeploy({ ...NO_DEPLOYMENT, router: CUSTOM }))
    .then(spawnAt("someOther"))
    .expect(invariant and state.props.router == CUSTOM and state.created.router == CUSTOM)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala:373
  run noRouterKeepsPropsRouterTest = init.then(withRouter(STRATEGIC_POOL)).then(withDeploy(DISPATCHER_DEPLOYMENT))
    .then(spawnAt("config"))
    .expect(invariant and state.props.router == STRATEGIC_POOL
      and state.created.router == { ...RANDOM_4, strategy: Named("stop"), resizer: Named("default-resizer") }
      and state.created.dispatcher == Named("deploy-dispatcher"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:115-116
  run consecutiveNamesTest = init.then(withDeploy(DISPATCHER_DEPLOYMENT)).then(withDeploy(MAILBOX_DEPLOYMENT))
    .then(withDeploy(NO_DEPLOYMENT)).then(withDeploy(OTHER_DISPATCHER_DEPLOYMENT))
    .expect(invariant and state.props.dispatcher == Named("other-dispatcher")
      and state.props.mailbox == Named("deploy-mailbox"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:109-117
  run pathScopeAndConfigTest = init.then(withDeploy(LOCAL_DEPLOYMENT))
    .then(withDeploy({ ...NO_DEPLOYMENT, config: Map("b" -> "later", "c" -> "later") }))
    .expect(invariant and state.props.path == "" and state.props.scope == LocalScope
      and state.props.config == Map("a" -> "deploy", "b" -> "later", "c" -> "later"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:203
  run localScopeKeepsItselfTest = init.then(withDeploy(FIRST_PART_DEPLOYMENT)).then(withDeploy(LOCAL_DEPLOYMENT))
    .expect(invariant and state.props.scope == LocalScope)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:182
  // A deployment asks the scope of a user for the scope to use, over another one of its kind and over any other.
  run userScopeDecidesTest = init.then(withDeploy(FIRST_PART_DEPLOYMENT)).then(withDeploy(SECOND_PART_DEPLOYMENT))
    .expect(invariant and state.props.scope == JoiningScope({ first: true, second: true }))
    .then(withDeploy(YIELDING_DEPLOYMENT))
    .expect(invariant and state.props.scope == JoiningScope({ first: true, second: true }))
    .then(withDeploy(LOCAL_DEPLOYMENT)).then(withDeploy(FIRST_PART_DEPLOYMENT))
    .expect(invariant and state.props.scope == JoiningScope({ first: true, second: false }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:182
  // A scope may also answer with the unset one.
  run yieldingScopeOverNoScopeTest = init.then(withDeploy(YIELDING_DEPLOYMENT))
    .expect(invariant and state.props.scope == NoScopeGiven)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:691-703
  run sectionNamesWinForPlainActorTest = init.then(withDeploy(DISPATCHER_DEPLOYMENT)).then(withDeploy(MAILBOX_DEPLOYMENT))
    .then(spawnAt("plain"))
    .expect(invariant and state.created.router == NO_ROUTER and state.created.dispatcher == Named("section-dispatcher")
      and state.created.mailbox == Named("deploy-mailbox"))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Balancing.scala:151-165
  run givenBalancingPoolTakesOnlyTheStrategyTest = init.then(withRouter(STRATEGIC_POOL))
    .then(withDeploy({ ...NO_DEPLOYMENT, router: BALANCING }))
    .expect(invariant and state.props.router == { ...BALANCING, strategy: Named("stop") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  run givenHashingPoolTakesTheHashMappingTest = init.then(withRouter(HASHING_POOL))
    .then(withDeploy({ ...NO_DEPLOYMENT, router: { ...HASHING_POOL, hashMapping: Unset } }))
    .expect(invariant and state.props.router == HASHING_POOL)
    .then(withRouter(STRATEGIC_POOL))
    .then(withDeploy({ ...NO_DEPLOYMENT, router: { ...HASHING_POOL, hashMapping: Unset } }))
    .expect(invariant and state.last == LayeringThrown and state.props.router == STRATEGIC_POOL)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:427-431
  run givenHashingGroupAndSectionHashingPoolTest = init.then(withRouter(HASHING_GROUP))
    .then(withDeploy({ ...NO_DEPLOYMENT, router: { ...HASHING_GROUP, hashMapping: Unset } }))
    .expect(invariant and state.props.router == HASHING_GROUP)
    .then(spawnAt("hashing"))
    .expect(invariant and state.created.refused)
    .then(withRouter(HASHING_POOL)).then(spawnAt("hashing"))
    .expect(invariant and not(state.created.refused)
      and state.created.router == { ...SECTION_HASHING_POOL, hashMapping: Named("code-mapping") })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/ConsistentHashing.scala:357-361
  run sectionHashingPoolRefusesAPoolTest = init.then(withRouter(ROUND_ROBIN_12)).then(spawnAt("hashing"))
    .expect(invariant and state.created.refused)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  run resizerObjectsLayerKeyByKeyTest = init.then(withDeploy(UPPER_9_DEPLOYMENT)).then(withDeploy(LOWER_2_DEPLOYMENT))
    .expect(invariant and state.props.resizer == { ...HELD_OBJECT, lower: Bound(2), upper: Bound(9) })
    .then(withDeploy(LOWER_2_UPPER_10_DEPLOYMENT))
    .expect(invariant and state.props.resizer == { ...HELD_OBJECT, lower: Bound(2), upper: Bound(10) })

  // fraktor-added: a bound that is written as 0 is held.
  run explicitZeroIsHeldTest = init.then(withDeploy(LOWER_2_UPPER_10_DEPLOYMENT)).then(withDeploy(LOWER_0_DEPLOYMENT))
    .expect(invariant and state.props.resizer.lower == Bound(0) and state.props.resizer.upper == Bound(10))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/Deployer.scala:112
  run exploringObjectsLayerKeyByKeyTest = init.then(withDeploy(EXPLORING_UPPER_9_DEPLOYMENT))
    .then(withDeploy(EXPLORING_ON_LOWER_2_DEPLOYMENT))
    .expect(invariant and state.props.exploring == { held: true, enabled: On, lower: Bound(2), upper: Bound(9) })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/Resizer.scala:80-90
  run resizerSelectionTest = init.then(parseSection("none"))
    .expect(invariant and state.parsed.resizer == NoResizer)
    .then(parseSection("partialResizer")).expect(invariant and state.parsed.resizer == DefaultResizer)
    .then(parseSection("resizerOff")).expect(invariant and state.parsed.resizer == DefaultResizer)
    .then(parseSection("exploringOn")).expect(invariant and state.parsed.resizer == ExploringResizer)
    .then(parseSection("exploringOff")).expect(invariant and state.parsed.resizer == NoResizer)
    .then(parseSection("both")).expect(invariant and state.parsed.resizer == BothRefused)

  // fraktor-added: the negative control breaks the rule of the section.
  run bugCodeBeatsSectionTest = init.then(withRouter(FROM_CONFIG)).then(withDeploy(ROUND_ROBIN_DEPLOYMENT))
    .then(bugSpawnCodeFirst).expect(not(sectionRouterWins) and state.created.router == ROUND_ROBIN_12)

  // fraktor-added: the negative control breaks the rule of the given settings.
  run bugEmptyNameOverridesTest = init.then(withDeploy(DISPATCHER_DEPLOYMENT)).then(bugWithDeployEmptyOverrides)
    .expect(not(givenSettingsWin) and state.props.dispatcher == Unset)

  // fraktor-added: the negative control breaks the rule of the given settings.
  run bugWholeObjectTest = init.then(withDeploy(UPPER_9_DEPLOYMENT)).then(bugWithDeployWholeObject)
    .expect(not(givenSettingsWin) and state.props.resizer.upper == NoBound)

  // fraktor-added: the negative control breaks the rule of the scopes.
  run bugScopeNotAskedTest = init.then(withDeploy(SECOND_PART_DEPLOYMENT)).then(bugWithDeployScopeNotAsked)
    .expect(not(givenScopeDecides) and state.props.scope == FIRST_PART_DEPLOYMENT.scope)

  // fraktor-added: the negative control breaks the choice of the resizer.
  run bugFactorySeesKeptSectionTest = init.then(bugParseFromKeptSection)
    .expect(not(resizerSelection) and not(state.parsed.factorySeesEnabled))

  // fraktor-added: the negative control breaks the choice of the resizer.
  run bugBothEnabledNotRefusedTest = init.then(bugParseTakesDefaultOfBoth)
    .expect(not(resizerSelection) and state.parsed.resizer == DefaultResizer)
}
