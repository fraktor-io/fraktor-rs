// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: a deployment given in code is layered over the props, and the
// deployment section of the path is layered over the props' router at the spawn.
// Layering in code (`withDeploy`):
// - actor/Props.scala:198,203: `withRouter(r)` replaces the router;
//   `withDeploy(d)` is `copy(deploy = d.withFallback(deploy))`.
// - actor/Deployer.scala:109-117: `Deploy.withFallback` keeps the path of
//   `this`, merges the config with `this` winning per key, takes the router
//   by `routerConfig.withFallback` and the scope by `scope.withFallback`, and
//   keeps a dispatcher or mailbox of `this` unless it is empty.
// - actor/Deployer.scala:203,214: `LocalScope` keeps itself, `NoScopeGiven`
//   gives the fallback.
// - routing/RouterConfig.scala:94: a group, a user's router and `FromConfig`
//   keep themselves; :373 `NoRouter` gives the fallback.
// - routing/RouterConfig.scala:114-133 (`overrideUnsetConfig`, the
//   `withFallback` of the pools, e.g. RoundRobin.scala:129): a pool keeps
//   itself over `NoRouter`; over another pool or `FromConfig` (a `Pool`,
//   RouterConfig.scala:305-309) it takes the supervisor strategy and the
//   resizer it leaves unset. Its size, router dispatcher and
//   `usePoolDispatcher` stay its own.
// Layering at the spawn:
// - actor/ActorRefProvider.scala:674-713: props without a router make a plain
//   actor; a dispatcher or mailbox the section of the path gives wins over
//   the props'.
// - actor/ActorRefProvider.scala:728-733: otherwise the section's router
//   falls back to the props' router; the routees keep the props' dispatcher
//   and mailbox (:743).
// - routing/RouterConfig.scala:322-323: `FromConfig` left after the layering
//   is refused ("Configuration missing for router").
// - actor-tests ConfiguredLocalRoutingSpec.scala:159-173 are the first two runs.
// The kind-by-kind rule of `withFallback`:
// - routing/RouterConfig.scala:94: `FromConfig`, a group and a user's router
//   keep themselves; :373 `NoRouter` gives the fallback.
// - routing/RouterConfig.scala:114-133 (`overrideUnsetConfig`, the
//   `withFallback` of the pools, e.g. RoundRobin.scala:129): a pool keeps
//   itself over `NoRouter`; over another `Pool` (`FromConfig` is one,
//   RouterConfig.scala:305-309) it takes the strategy and the resizer it
//   leaves unset. Its size, router dispatcher and `usePoolDispatcher` stay.
// - routing/Balancing.scala:151-165: `BalancingPool` takes only the strategy.
// - routing/ConsistentHashing.scala:357-361: `ConsistentHashingPool` fills
//   from `FromConfig` and `NoRouter`, takes the hash mapping of another
//   `ConsistentHashingPool` and fills from it, and throws on any other router.
// - routing/ConsistentHashing.scala:427-431: `ConsistentHashingGroup` keeps
//   itself over `FromConfig` and `NoRouter`, takes the hash mapping of another
//   `ConsistentHashingGroup`, and throws on any other router.
module deploy_fallback {
  // kind is "none" (NoRouter), "pool", "balancingPool", "chPool",
  // "fromConfig", "group", "chGroup" or "custom". logic names the routing
  // logic of a pool or group. An empty strategy is
  // `Pool.defaultSupervisorStrategy`, an empty resizer is `None`, and an empty
  // hash mapping is `emptyConsistentHashMapping`.
  type Router = {
    kind: str, logic: str, size: int, strategy: str, resizer: str, routerDispatcher: str, usePoolDispatcher: bool,
    hashMapping: str,
  }
  // An empty scope is `NoScopeGiven`, an empty dispatcher or mailbox is
  // `NoDispatcherGiven` or `NoMailboxGiven`.
  // A key of the configuration whose value is an object, `resizer` or
  // `optimal-size-exploring-resizer`: whether the configuration holds it, its
  // `enabled` ("" unset, "on" or "off"), and its `lower-bound` and
  // `upper-bound` with whether the object holds each.
  type Obj = { held: bool, enabled: str, hasLower: bool, lower: int, hasUpper: bool, upper: int }
  type Deployment = {
    path: str, config: str -> str, resizer: Obj, exploring: Obj, router: Router, scope: str, dispatcher: str,
    mailbox: str,
  }
  // What the deployer makes of a section's resizers (`Deployer.scala:271-305`,
  // `Resizer.scala:80-90`): the resizer of a pool ("none", "default",
  // "exploring" or "refused"), whether a user's router is given `resizer`
  // enabled, and the `resizer.enabled` the deployment keeps.
  type Parsed = { parsed: bool, resizer: str, factorySeesEnabled: bool, keptEnabled: str }
  // What the last spawn made: nothing yet, a refusal, a router head, or a
  // plain actor (router kind "none").
  type Created = {
    spawned: bool, name: str, refused: bool, router: Router, dispatcher: str, mailbox: str,
  }
  // The outcome of `withFallback`: the router, or a thrown `IllegalArgumentException`.
  type Layered = { thrown: bool, router: Router }

  pure val unset = {
    kind: "none", logic: "", size: 0, strategy: "", resizer: "", routerDispatcher: "default-dispatcher",
    usePoolDispatcher: false, hashMapping: "",
  }
  pure val noRouter = unset
  pure val fromConfig = { ...unset, kind: "fromConfig" }
  pure def pool(logic: str, n: int): Router = { ...unset, kind: "pool", logic: logic, size: n }
  pure val roundRobin12 = pool("roundRobin", 12)
  pure val random4 = { ...pool("random", 4), usePoolDispatcher: true }
  pure val strategicPool = { ...pool("random", 3), strategy: "stop", resizer: "default-resizer" }
  pure val ownPool = { ...pool("smallestMailbox", 5), routerDispatcher: "head-dispatcher", usePoolDispatcher: true }
  pure val balancing = { ...unset, kind: "balancingPool", logic: "balancing", size: 2 }
  pure val hashingPool = { ...unset, kind: "chPool", logic: "consistentHashing", size: 3, hashMapping: "code-mapping" }
  pure val sectionHashingPool = { ...unset, kind: "chPool", logic: "consistentHashing", size: 6 }
  pure val configuredFromConfig = { ...fromConfig, strategy: "restart", resizer: "code-resizer" }
  pure val group = { ...unset, kind: "group", logic: "roundRobin", size: 2 }
  pure val hashingGroup = { ...unset, kind: "chGroup", logic: "consistentHashing", size: 2, hashMapping: "group-mapping" }
  pure val custom = { ...unset, kind: "custom", logic: "myRouter" }

  pure val noObj = { held: false, enabled: "", hasLower: false, lower: 0, hasUpper: false, upper: 0 }
  pure val heldObj = { ...noObj, held: true }
  pure val noDeployment: Deployment = {
    path: "", config: Map(), resizer: noObj, exploring: noObj, router: noRouter, scope: "", dispatcher: "",
    mailbox: "",
  }
  pure val roundRobinDeployment = { ...noDeployment, router: roundRobin12 }
  pure val ownPoolDeployment = { ...noDeployment, router: ownPool }
  pure val balancingDeployment = { ...noDeployment, router: balancing }
  pure val hashingPoolDeployment = { ...noDeployment, router: { ...hashingPool, hashMapping: "" } }
  pure val hashingGroupDeployment = { ...noDeployment, router: { ...hashingGroup, hashMapping: "" } }
  pure val fromConfigDeployment = { ...noDeployment, router: configuredFromConfig }
  pure val groupDeployment = { ...noDeployment, router: group }
  pure val customDeployment = { ...noDeployment, router: custom }
  pure val dispatcherDeployment = { ...noDeployment, dispatcher: "deploy-dispatcher" }
  pure val otherDispatcherDeployment = { ...noDeployment, dispatcher: "other-dispatcher" }
  pure val mailboxDeployment = { ...noDeployment, mailbox: "deploy-mailbox" }
  pure val upper9Deployment = { ...noDeployment, resizer: { ...heldObj, hasUpper: true, upper: 9 } }
  pure val lower2Deployment = { ...noDeployment, resizer: { ...heldObj, hasLower: true, lower: 2 } }
  pure val lower0Deployment = { ...noDeployment, resizer: { ...heldObj, hasLower: true, lower: 0 } }
  pure val lower2Upper10Deployment =
    { ...noDeployment, resizer: { ...heldObj, hasLower: true, lower: 2, hasUpper: true, upper: 10 } }
  pure val exploringUpper9Deployment = { ...noDeployment, exploring: { ...heldObj, hasUpper: true, upper: 9 } }
  pure val exploringOnLower2Deployment =
    { ...noDeployment, exploring: { ...heldObj, enabled: "on", hasLower: true, lower: 2 } }
  pure val localDeployment = {
    ...noDeployment, path: "/local", scope: "local", config: Map("a" -> "deploy", "b" -> "deploy"),
  }
  pure val deployments = Set(
    noDeployment, roundRobinDeployment, ownPoolDeployment, balancingDeployment, hashingPoolDeployment,
    hashingGroupDeployment, fromConfigDeployment, groupDeployment, customDeployment, dispatcherDeployment,
    otherDispatcherDeployment, mailboxDeployment, localDeployment, upper9Deployment, lower2Deployment,
    lower0Deployment, lower2Upper10Deployment, exploringUpper9Deployment, exploringOnLower2Deployment,
  )

  // Sections as written that the deployer parses.
  pure val partialResizerSection = lower2Deployment
  pure val resizerOffSection = { ...noDeployment, resizer: { ...heldObj, enabled: "off" } }
  pure val exploringOnSection = { ...noDeployment, exploring: { ...heldObj, enabled: "on" } }
  pure val exploringOffSection = { ...noDeployment, exploring: { ...heldObj, enabled: "off" } }
  pure val bothSection = { ...partialResizerSection, exploring: { ...heldObj, enabled: "on" } }
  pure val parsedSections: str -> Deployment = Map(
    "none" -> noDeployment, "partialResizer" -> partialResizerSection, "resizerOff" -> resizerOffSection,
    "exploringOn" -> exploringOnSection, "exploringOff" -> exploringOffSection, "both" -> bothSection,
  )
  pure val routers = Set(noRouter, fromConfig, strategicPool, roundRobin12, hashingPool, hashingGroup)

  // The sections of the system: `/config` is a RandomPool(4) with a
  // pool-dispatcher, `/hashing` a ConsistentHashingPool(6), `/plain` names a
  // dispatcher and no router, and `someOther` has no section.
  pure val sections: str -> Deployment = Map(
    "config" -> { ...noDeployment, path: "/config", router: random4 },
    "hashing" -> { ...noDeployment, path: "/hashing", router: sectionHashingPool },
    "plain" -> { ...noDeployment, path: "/plain", dispatcher: "section-dispatcher" },
  )
  pure val names = Set("config", "hashing", "plain", "someOther")

  pure def isPool(r: Router): bool = Set("pool", "balancingPool", "chPool", "fromConfig").contains(r.kind)

  // What `preferred.withFallback(fallback)` keeps, by kind:
  // "takeFallback", "keepPreferred", "fillUnset", "fillStrategy" (no resizer),
  // "fillUnsetAndHash", "takeHash" or "refuse".
  pure def verdict(preferred: Router, fallback: Router): str =
    if (preferred.kind == "none") "takeFallback"
    else if (preferred.kind == "pool") (if (isPool(fallback)) "fillUnset" else "keepPreferred")
    else if (preferred.kind == "balancingPool") (if (isPool(fallback)) "fillStrategy" else "keepPreferred")
    else if (preferred.kind == "chPool") (
      if (fallback.kind == "none") "keepPreferred"
      else if (fallback.kind == "fromConfig") "fillUnset"
      else if (fallback.kind == "chPool") "fillUnsetAndHash"
      else "refuse"
    )
    else if (preferred.kind == "chGroup") (
      if (fallback.kind == "none" or fallback.kind == "fromConfig") "keepPreferred"
      else if (fallback.kind == "chGroup") "takeHash"
      else "refuse"
    )
    else "keepPreferred"

  pure def filled(preferred: Router, fallback: Router, resizer: bool): Router = {
    ...preferred,
    strategy: if (preferred.strategy == "") fallback.strategy else preferred.strategy,
    resizer: if (resizer and preferred.resizer == "") fallback.resizer else preferred.resizer,
  }

  pure def routerWithFallback(preferred: Router, fallback: Router): Layered = {
    val v = verdict(preferred, fallback)
    if (v == "refuse") { thrown: true, router: preferred }
    else if (v == "takeFallback") { thrown: false, router: fallback }
    else if (v == "fillUnset") { thrown: false, router: filled(preferred, fallback, true) }
    else if (v == "fillStrategy") { thrown: false, router: filled(preferred, fallback, false) }
    else if (v == "fillUnsetAndHash")
      { thrown: false, router: { ...filled(preferred, fallback, true), hashMapping: fallback.hashMapping } }
    else if (v == "takeHash") { thrown: false, router: { ...preferred, hashMapping: fallback.hashMapping } }
    else { thrown: false, router: preferred }
  }

  pure def givenOr(preferred: str, fallback: str): str = if (preferred == "") fallback else preferred

  pure def configWithFallback(preferred: str -> str, fallback: str -> str): str -> str =
    preferred.keys().union(fallback.keys())
      .mapBy(k => if (preferred.keys().contains(k)) preferred.get(k) else fallback.get(k))

  // `Config.withFallback` at a key whose value is an object: two objects are
  // merged key by key; otherwise the one held wins.
  pure def objWithFallback(preferred: Obj, fallback: Obj): Obj =
    if (preferred.held and fallback.held)
      {
        held: true,
        enabled: givenOr(preferred.enabled, fallback.enabled),
        hasLower: preferred.hasLower or fallback.hasLower,
        lower: if (preferred.hasLower) preferred.lower else fallback.lower,
        hasUpper: preferred.hasUpper or fallback.hasUpper,
        upper: if (preferred.hasUpper) preferred.upper else fallback.upper,
      }
    else if (preferred.held) preferred
    else fallback

  // `parseConfig` and `createRouterConfig` (`Deployer.scala:271-305`): the
  // deployment fills `enabled = off` in where the section leaves it; the
  // router is built from it with `resizer.enabled = on` when the section as
  // written holds `resizer`; `Resizer.fromConfig` enables each resizer whose
  // `enabled` reads on and refuses both (`Resizer.scala:80-90`).
  pure def parse(section: Deployment): Parsed = {
    val defaultOn = section.resizer.held or section.resizer.enabled == "on"
    val exploringOn = section.exploring.enabled == "on"
    {
      parsed: true,
      resizer: if (defaultOn and exploringOn) "refused" else if (defaultOn) "default"
        else if (exploringOn) "exploring" else "none",
      factorySeesEnabled: defaultOn,
      keptEnabled: if (section.resizer.enabled == "") "off" else section.resizer.enabled,
    }
  }

  pure def deployWithFallback(d: Deployment, other: Deployment): Deployment = {
    path: d.path,
    config: configWithFallback(d.config, other.config),
    resizer: objWithFallback(d.resizer, other.resizer),
    exploring: objWithFallback(d.exploring, other.exploring),
    router: routerWithFallback(d.router, other.router).router,
    scope: givenOr(d.scope, other.scope),
    dispatcher: givenOr(d.dispatcher, other.dispatcher),
    mailbox: givenOr(d.mailbox, other.mailbox),
  }

  pure def spawn(p: Deployment, name: str): Created = {
    val section = if (sections.keys().contains(name)) sections.get(name) else noDeployment
    if (p.router.kind == "none")
      {
        spawned: true, name: name, refused: false, router: noRouter,
        dispatcher: givenOr(section.dispatcher, p.dispatcher), mailbox: givenOr(section.mailbox, p.mailbox),
      }
    else {
      val r = routerWithFallback(section.router, p.router)
      {
        spawned: true, name: name, refused: r.thrown or r.router.kind == "fromConfig", router: r.router,
        dispatcher: p.dispatcher, mailbox: p.mailbox,
      }
    }
  }

  // The deployment of the props, the last action ("withRouter", "withDeploy"
  // or "spawnAt"), and, for the last `withDeploy`, the props before it and the
  // deployment it gave.
  var props: Deployment
  var last: str
  var before: Deployment
  var given: Deployment
  var created: Created
  var parsed: Parsed

  action init = all {
    props' = noDeployment,
    last' = "init",
    before' = noDeployment,
    given' = noDeployment,
    created' = { spawned: false, name: "", refused: false, router: noRouter, dispatcher: "", mailbox: "" },
    parsed' = { parsed: false, resizer: "none", factorySeesEnabled: false, keptEnabled: "" },
  }

  action withRouter(r: Router): bool = all {
    props' = { ...props, router: r },
    last' = "withRouter",
    before' = before,
    given' = given,
    created' = created,
    parsed' = parsed,
  }

  action withDeploy(d: Deployment): bool = {
    val thrown = routerWithFallback(d.router, props.router).thrown
    all {
    props' = if (thrown) props else deployWithFallback(d, props),
    last' = if (thrown) "thrown" else "withDeploy",
    before' = props,
    given' = d,
    created' = created,
    parsed' = parsed,
    }
  }

  action spawnAt(name: str): bool = all {
    props' = props,
    last' = "spawnAt",
    before' = before,
    given' = given,
    created' = spawn(props, name),
    parsed' = parsed,
  }

  action parseSection(name: str): bool = all {
    props' = props,
    last' = "parse",
    before' = before,
    given' = parsedSections.get(name),
    created' = created,
    parsed' = parse(parsedSections.get(name)),
  }

  action step = any {
    nondet name = oneOf(parsedSections.keys())
    parseSection(name),
    nondet r = oneOf(routers)
    withRouter(r),
    nondet d = oneOf(deployments)
    withDeploy(d),
    nondet n = oneOf(names)
    spawnAt(n),
  }

  // Layering in code: the path is the given one; a config key, scope,
  // dispatcher or mailbox the deployment gives wins, and one it leaves
  // unset keeps the props'.
  val givenSettingsWin = last == "withDeploy" implies all {
    props.path == given.path,
    given.config.keys().forall(k => props.config.get(k) == given.config.get(k)),
    before.config.keys().forall(k => given.config.keys().contains(k) or props.config.get(k) == before.config.get(k)),
    props.scope == (if (given.scope != "") given.scope else before.scope),
    props.dispatcher == (if (given.dispatcher != "") given.dispatcher else before.dispatcher),
    props.mailbox == (if (given.mailbox != "") given.mailbox else before.mailbox),
    props.resizer.held == (given.resizer.held or before.resizer.held),
    given.resizer.hasLower implies (props.resizer.hasLower and props.resizer.lower == given.resizer.lower),
    given.resizer.hasUpper implies (props.resizer.hasUpper and props.resizer.upper == given.resizer.upper),
    (before.resizer.held and not(given.resizer.hasLower)) implies props.resizer.lower == before.resizer.lower,
    (before.resizer.held and not(given.resizer.hasUpper)) implies props.resizer.upper == before.resizer.upper,
    given.exploring.hasLower implies props.exploring.lower == given.exploring.lower,
    (before.exploring.held and not(given.exploring.hasUpper)) implies props.exploring.upper == before.exploring.upper,
    given.exploring.enabled != "" implies props.exploring.enabled == given.exploring.enabled,
  }

  pure def isPoolKind(kind: str): bool = Set("pool", "balancingPool", "chPool").contains(kind)

  // Layering in code: NoRouter keeps the props' router; FromConfig, a group and
  // a user's router replace it whole; a pool keeps its own logic, size, router
  // dispatcher and pool dispatcher and takes only an unset strategy (and,
  // unless it is a balancing pool, an unset resizer) from a pool or FromConfig
  // of the props; the consistent-hashing kinds take the props' hash mapping
  // when the props hold the same kind.
  val givenRouterLayers = last == "withDeploy" implies all {
    given.router.kind == "none" implies props.router == before.router,
    Set("fromConfig", "group", "custom").contains(given.router.kind) implies props.router == given.router,
    given.router.kind == "chGroup" implies props.router == {
      ...given.router, hashMapping: if (before.router.kind == "chGroup") before.router.hashMapping else given.router.hashMapping,
    },
    isPoolKind(given.router.kind) implies all {
      props.router.kind == given.router.kind,
      props.router.logic == given.router.logic,
      props.router.size == given.router.size,
      props.router.routerDispatcher == given.router.routerDispatcher,
      props.router.usePoolDispatcher == given.router.usePoolDispatcher,
      props.router.strategy == (if (given.router.strategy == "" and isPool(before.router)) before.router.strategy
        else given.router.strategy),
      props.router.resizer == (if (given.router.resizer == "" and isPool(before.router)
        and given.router.kind != "balancingPool") before.router.resizer else given.router.resizer),
      props.router.hashMapping == (if (given.router.kind == "chPool" and before.router.kind == "chPool")
        before.router.hashMapping else given.router.hashMapping),
    },
  }

  // A consistent-hashing router given over a router of another kind throws and
  // leaves the props as they were.
  val mismatchedHashingThrows = last == "thrown" implies all {
    props == before,
    Set("chPool", "chGroup").contains(given.router.kind),
    not(Set("none", "fromConfig", given.router.kind).contains(before.router.kind)),
  }

  // Layering at the spawn: the router of a section pool wins over the props'
  // router, which only fills what the section leaves unset.
  val sectionRouterWins =
    (last == "spawnAt" and created.spawned and not(created.refused) and created.router.kind != "none"
      and sections.keys().contains(created.name) and sections.get(created.name).router.kind != "none")
      implies all {
        created.router.kind == sections.get(created.name).router.kind,
        created.router.logic == sections.get(created.name).router.logic,
        created.router.size == sections.get(created.name).router.size,
        created.router.usePoolDispatcher == sections.get(created.name).router.usePoolDispatcher,
      }

  // A router head is refused when FromConfig is left after the layering, or
  // when a consistent-hashing section meets a router of another kind.
  val refusalHasACause = (last == "spawnAt" and created.spawned and created.refused) implies (
    created.router.kind == "fromConfig"
      or (created.name == "hashing" and not(Set("none", "fromConfig", "chPool").contains(props.router.kind)))
  )

  // Layering at the spawn: a plain actor takes the dispatcher and mailbox the
  // section gives.
  val sectionNamesWin =
    (last == "spawnAt" and created.spawned and created.router.kind == "none" and sections.keys().contains(created.name)
      and sections.get(created.name).dispatcher != "")
      implies created.dispatcher == sections.get(created.name).dispatcher

  // The deployer enables `resizer` for a section that holds it at all, even
  // with `enabled = off`, and hands a user's router the same; it keeps the
  // section's own `enabled`; it enables the exploring one only for `on`, and
  // refuses both.
  val resizerSelection = (last == "parse") implies all {
    parsed.factorySeesEnabled == (given.resizer.held or given.resizer.enabled == "on"),
    parsed.keptEnabled == (if (given.resizer.enabled == "") "off" else given.resizer.enabled),
    (given.resizer.held and given.exploring.enabled == "on") implies parsed.resizer == "refused",
    (given.resizer.held and given.exploring.enabled != "on") implies parsed.resizer == "default",
    (not(given.resizer.held) and given.exploring.enabled == "on") implies parsed.resizer == "exploring",
    (not(given.resizer.held) and given.exploring.enabled != "on") implies parsed.resizer == "none",
  }

  val invariant = all {
    resizerSelection,
    givenSettingsWin, givenRouterLayers, mismatchedHashingThrows, sectionRouterWins, refusalHasACause, sectionNamesWin,
  }

  // ConfiguredLocalRoutingSpec.scala:159-165.
  run overridableInExplicitDeploymentTest = init.then(withRouter(fromConfig)).then(withDeploy(roundRobinDeployment))
    .then(spawnAt("someOther"))
    .expect(invariant and not(created.refused) and created.router == roundRobin12)

  // ConfiguredLocalRoutingSpec.scala:167-173.
  run overridableInConfigEvenWithExplicitDeploymentTest = init.then(withRouter(fromConfig))
    .then(withDeploy(roundRobinDeployment)).then(spawnAt("config"))
    .expect(invariant and not(created.refused) and created.router == random4)

  // A pool given in code takes the strategy and the resizer it leaves unset
  // from the props' pool, and keeps its own router dispatcher and pool dispatcher.
  run givenPoolFillsUnsetFromPropsPoolTest = init.then(withRouter(strategicPool)).then(withDeploy(ownPoolDeployment))
    .expect(invariant and props.router == { ...ownPool, strategy: "stop", resizer: "default-resizer" })

  // FromConfig given in code replaces the props' pool whole; with no section
  // it is refused, and a section pool takes its strategy and resizer.
  run givenFromConfigReplacesPoolTest = init.then(withRouter(strategicPool)).then(withDeploy(fromConfigDeployment))
    .then(spawnAt("someOther")).then(spawnAt("config"))
    .expect(invariant and props.router == configuredFromConfig
      and created.router == { ...random4, strategy: "restart", resizer: "code-resizer" })

  // A group and a user's router given in code replace whatever the props hold.
  run givenGroupAndCustomReplaceTest = init.then(withRouter(strategicPool)).then(withDeploy(groupDeployment))
    .then(withDeploy(customDeployment)).then(spawnAt("someOther"))
    .expect(invariant and props.router == custom and created.router == custom)

  // NoRouter given in code keeps the props' router; a section pool fills
  // what it leaves unset from it.
  run noRouterKeepsPropsRouterTest = init.then(withRouter(strategicPool)).then(withDeploy(dispatcherDeployment))
    .then(spawnAt("config"))
    .expect(invariant and props.router == strategicPool
      and created.router == { ...random4, strategy: "stop", resizer: "default-resizer" }
      and created.dispatcher == "deploy-dispatcher")

  // Deployer.scala:115-116 over consecutive deployments: a given name wins,
  // an empty one keeps the props'; the latest given wins.
  run consecutiveNamesTest = init.then(withDeploy(dispatcherDeployment)).then(withDeploy(mailboxDeployment))
    .then(withDeploy(noDeployment)).then(withDeploy(otherDispatcherDeployment))
    .expect(invariant and props.dispatcher == "other-dispatcher" and props.mailbox == "deploy-mailbox")

  // Path, scope and config given in code are kept on the props: the path is
  // the latest given, and an empty path or scope or a missing key keeps nothing
  // or the props' value respectively.
  run pathScopeAndConfigTest = init.then(withDeploy(localDeployment))
    .then(withDeploy({ ...noDeployment, config: Map("b" -> "later", "c" -> "later") }))
    .expect(invariant and props.path == "" and props.scope == "local"
      and props.config == Map("a" -> "deploy", "b" -> "later", "c" -> "later"))

  // A plain actor takes the dispatcher the section names over the one given in code.
  run sectionNamesWinForPlainActorTest = init.then(withDeploy(dispatcherDeployment)).then(withDeploy(mailboxDeployment))
    .then(spawnAt("plain"))
    .expect(invariant and created.router == noRouter and created.dispatcher == "section-dispatcher"
      and created.mailbox == "deploy-mailbox")

  // Balancing.scala:151-165: a balancing pool takes the props' strategy and no resizer.
  run givenBalancingPoolTakesOnlyTheStrategyTest = init.then(withRouter(strategicPool))
    .then(withDeploy(balancingDeployment))
    .expect(invariant and props.router == { ...balancing, strategy: "stop" })

  // ConsistentHashing.scala:357-361: a consistent-hashing pool given in code
  // takes the props' hash mapping, and refuses a pool of another kind.
  run givenHashingPoolTakesTheHashMappingTest = init.then(withRouter(hashingPool))
    .then(withDeploy(hashingPoolDeployment)).then(withRouter(strategicPool)).then(withDeploy(hashingPoolDeployment))
    .expect(invariant and last == "thrown" and props.router == strategicPool)

  // ConsistentHashing.scala:427-431: a consistent-hashing group given in code
  // takes the props' hash mapping, and a section consistent-hashing pool
  // refuses props of another kind at the spawn.
  run givenHashingGroupAndSectionHashingPoolTest = init.then(withRouter(hashingGroup))
    .then(withDeploy(hashingGroupDeployment)).then(spawnAt("hashing")).then(withRouter(hashingPool))
    .then(spawnAt("hashing"))
    .expect(invariant and props.router == hashingPool and not(created.refused)
      and created.router == { ...sectionHashingPool, hashMapping: "code-mapping" })

  run sectionHashingPoolRefusesAPoolTest = init.then(withRouter(roundRobin12)).then(spawnAt("hashing"))
    .expect(invariant and created.refused)

  // Negative controls, outside `step`: the code deployment wins over the
  // section at the spawn, and an empty dispatcher or mailbox of the deployment
  // replaces the props'. The replay's mutants make the same changes.
  action bugSpawnCodeFirstAt(name: str): bool = all {
    props' = props,
    last' = "spawnAt",
    before' = before,
    given' = given,
    created' = { ...spawn(props, name), router: routerWithFallback(props.router, sections.get(name).router).router },
    parsed' = parsed,
  }

  run bugCodeBeatsSectionTest = init.then(withRouter(fromConfig)).then(withDeploy(roundRobinDeployment))
    .then(bugSpawnCodeFirstAt("config"))
    .expect(not(sectionRouterWins) and created.router == roundRobin12)

  action bugWithDeployEmptyOverrides(d: Deployment): bool = all {
    props' = { ...deployWithFallback(d, props), dispatcher: d.dispatcher, mailbox: d.mailbox },
    last' = "withDeploy",
    before' = props,
    given' = d,
    created' = created,
    parsed' = parsed,
  }

  run bugEmptyNameOverridesTest = init.then(withDeploy(dispatcherDeployment))
    .then(bugWithDeployEmptyOverrides(mailboxDeployment))
    .expect(not(givenSettingsWin) and props.dispatcher == "")

  // `Config.withFallback` merges the `resizer` objects key by key: over a
  // lower `upper-bound = 9`, an upper `lower-bound = 2` reads 2 and 9, and an
  // upper that also writes `upper-bound = 10` reads 2 and 10.
  run resizerObjectsLayerKeyByKeyTest = init.then(withDeploy(upper9Deployment)).then(withDeploy(lower2Deployment))
    .then(withDeploy(lower2Upper10Deployment))
    .expect(invariant and props.resizer == { ...heldObj, hasLower: true, lower: 2, hasUpper: true, upper: 10 })

  // Negative control: the upper object is taken whole and the lower
  // `upper-bound = 9` is lost. The replay's `nested_whole` mutant does the same.
  action bugWithDeployWholeObject(d: Deployment): bool = all {
    props' = { ...deployWithFallback(d, props), resizer: if (d.resizer.held) d.resizer else props.resizer },
    last' = "withDeploy",
    before' = props,
    given' = d,
    created' = created,
    parsed' = parsed,
  }

  run bugWholeObjectTest = init.then(withDeploy(upper9Deployment)).then(bugWithDeployWholeObject(lower2Deployment))
    .expect(not(givenSettingsWin) and props.resizer == { ...heldObj, hasLower: true, lower: 2 })

  // An explicit `lower-bound = 0` is held, not unset.
  run explicitZeroIsHeldTest = init.then(withDeploy(lower2Upper10Deployment)).then(withDeploy(lower0Deployment))
    .expect(invariant and props.resizer.hasLower and props.resizer.lower == 0 and props.resizer.upper == 10)

  // The exploring objects are layered key by key too.
  run exploringObjectsLayerKeyByKeyTest = init.then(withDeploy(exploringUpper9Deployment))
    .then(withDeploy(exploringOnLower2Deployment))
    .expect(invariant and props.exploring.enabled == "on" and props.exploring.lower == 2
      and props.exploring.upper == 9)

  // Deployer.scala:271-305 and Resizer.scala:80-90 over each kind of section.
  run resizerSelectionTest = init.then(parseSection("none")).then(parseSection("partialResizer"))
    .then(parseSection("resizerOff")).then(parseSection("exploringOn")).then(parseSection("exploringOff"))
    .then(parseSection("both"))
    .expect(invariant and parsed.resizer == "refused")

  // Negative control: the router is built from the kept section, so a user's
  // router sees `resizer.enabled = off` for a section that holds `resizer`.
  action bugParseFromKeptSection(name: str): bool = all {
    props' = props,
    last' = "parse",
    before' = before,
    given' = parsedSections.get(name),
    created' = created,
    parsed' = { ...parse(parsedSections.get(name)), factorySeesEnabled: parsedSections.get(name).resizer.enabled == "on" },
  }

  run bugFactorySeesKeptSectionTest = init.then(bugParseFromKeptSection("partialResizer"))
    .expect(not(resizerSelection) and not(parsed.factorySeesEnabled))

  // Negative control: a section enabling both resizers is not refused and takes
  // the default one. The replay's `both_enabled_not_refused` mutant does the same.
  action bugParseTakesDefaultOfBoth(name: str): bool = all {
    props' = props,
    last' = "parse",
    before' = before,
    given' = parsedSections.get(name),
    created' = created,
    parsed' = { ...parse(parsedSections.get(name)), resizer: "default" },
  }

  run bugBothEnabledNotRefusedTest = init.then(bugParseTakesDefaultOfBoth("both"))
    .expect(not(resizerSelection) and parsed.resizer == "default")
}
