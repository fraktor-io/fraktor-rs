// spec-kind: interface
// A system whose `/user` is a guardian that the user has written (#734), and
// every way in which it ends.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - `ActorSystemImpl` takes `guardianProps` (`ActorSystem.scala:827-834`), and
//   `/user` is an actor of these props, a child of `/`
//   (`ActorRefProvider.scala:565-591`). A top-level actor from outside is
//   refused, whatever else holds (`ActorSystem.scala:944-968`).
// - `/system` watches `/user`, and `/` watches `/system`. Each stops after the
//   one that it watches (`ActorRefProvider.scala:327`, `:346-377`, `:620-627`).
// - An actor that stops asks each of its children to stop and waits for them
//   (`dungeon/FaultHandling.scala:180-212`). So `/` asks `/user`, and `/user`
//   asks its own children. `/user` does so between two messages. While it
//   handles one, it goes on, and creates children too
//   (`dungeon/Children.scala:313-314`).
// - `/` stops a `/user` that fails (`ActorRefProvider.scala:525-529`), and then
//   the system does not end with a failure. A guardian that stops takes no
//   message any more, a `Kill` neither (`dungeon/FaultHandling.scala:200-203`).
//
// Different from Pekko until #2688: a failure of `/` itself makes
// `whenTerminated` fail. In Pekko it never completes, because nobody takes the
// notice of the end of `/` after that failure (`ActorRefProvider.scala:462`,
// `:482-491`).
//
// Left open, as in Pekko: a `/` that is stopped or killed asks `/system` and
// `/user` at once (`dungeon/FaultHandling.scala:188`), so the actor of
// `/system` can stop before or after those of `/user`. `stops` leaves it out
// then. Children stop in any order as well, so they share one entry.
//
// Not modelled: the events of a failure, the dead letters, the hooks of
// `/system`, and an actor of `/system` that is slow to stop.
module custom_guardian {
  // What happens at a step, for the replay (`mbt::actionTaken` as a sum type).
  type Input =
    // The system starts. The guardian may have a child, and `/system` an actor.
    | Start({ child: bool, service: bool })
    // Somebody outside asks for a top-level actor.
    | CreateOutside
    // The guardian takes a message and returns from it at once.
    | TellGuardian
    // The guardian takes a message that keeps it busy.
    | StartWork
    // The busy guardian creates a child, with a name of its own or without.
    | CreateChild({ name: str })
    // The busy guardian returns from its message, or fails in it.
    | FinishWork({ fails: bool })
    // Somebody ends the system in this way.
    | End({ way: str })
    | Idle

  type State = {
    // "running", "busy" or "stopped".
    guardian: str,
    // Each child of the guardian: "running" or "stopped".
    children: str -> str,
    // The actor of `/system`: "none", "running" or "stopped".
    service: str,
    // Whether `/system` has stopped.
    systemStopped: bool,
    ended: bool,
    // How `whenTerminated` completes: "", "ok" or "failed".
    outcome: str,
    // The post stops in their order.
    stops: List[str],
    // The top-level creations from outside.
    refused: int,
    accepted: int,
    // The messages the guardian took.
    told: int,
    // The children the guardian asked for and did not get.
    denied: int,

    // The rest is known to the model alone.
    // Whether a busy guardian has been asked to stop.
    asked: bool,
    // `/`: "running", "stopped" or "failed".
    root: str,
    // Which guardian stopped first: "", "/user", "/system", or "/" where
    // their order is open.
    first: str,
  }

  var now: State
  var input: Input

  // The guardian stops itself, takes a `PoisonPill` or fails, or somebody asks
  // the system to terminate.
  pure val USER_WAYS = Set("stopGuardian", "poisonGuardian", "failGuardian", "terminate")
  // Somebody stops `/system` or `/`, or sends it a `PoisonPill` or a `Kill`.
  pure val SYSTEM_WAYS = Set("stopSystem", "poisonSystem", "killSystem")
  pure val ROOT_WAYS = Set("stopRoot", "poisonRoot", "killRoot")
  pure val ALL_WAYS = USER_WAYS.union(SYSTEM_WAYS).union(ROOT_WAYS)

  pure def stopped(actor: str): str = if (actor == "running") "stopped" else actor

  // The post stops of a system that has ended, by the guardian that stopped first.
  pure def order(first: str, children: bool, service: bool): List[str] = {
    val ofUser = if (children) ["children", "guardian"] else ["guardian"]
    if (not(service) or first == "/") ofUser
    else if (first == "/user") ofUser.append("service")
    else ["service"].concat(ofUser)
  }

  // The guardian stops after its children, and the system ends.
  pure def guardianStops(s: State): State = {
    val first = if (s.first == "") "/user" else s.first
    {
      ...s,
      guardian: "stopped",
      children: s.children.keys().mapBy(name => "stopped"),
      service: stopped(s.service),
      systemStopped: true,
      ended: true,
      outcome: if (s.root == "failed") "failed" else "ok",
      stops: order(first, s.children.keys() != Set(), s.service != "none"),
      asked: false,
      root: stopped(s.root),
      first: first,
    }
  }

  // A busy guardian stops when it is done with its message.
  pure def askGuardian(s: State): State =
    if (s.guardian == "busy") { ...s, asked: true } else guardianStops(s)

  // `/system` stops with its actor, and `/` stops or has failed. The place of
  // that actor in the order is known when `/` waits for `/system` before it
  // asks the guardian, and when the guardian is busy.
  pure def systemStops(s: State, way: str): State = {
    val first = if (ROOT_WAYS.contains(way) and s.guardian != "busy") "/" else "/system"
    {
      ...s,
      service: stopped(s.service),
      systemStopped: true,
      stops: if (s.service == "running" and first == "/system") ["service"] else [],
      root: if (way == "killRoot") "failed" else "stopped",
      first: first,
    }
  }

  // A guardian that has stopped or failed takes nothing any more.
  pure def endsBy(s: State, way: str): State =
    if (USER_WAYS.contains(way)) askGuardian(s)
    else if (if (SYSTEM_WAYS.contains(way)) s.systemStopped else s.root != "running") s
    else askGuardian(systemStops(s, way))

  action take(taken: Input, state: State): bool = all { input' = taken, now' = state }

  action start(child: bool, service: bool): bool =
    take(Start({ child: child, service: service }), {
      guardian: "running",
      children: if (child) Map("child" -> "running") else Map(),
      service: if (service) "running" else "none",
      systemStopped: false,
      ended: false,
      outcome: "",
      stops: [],
      refused: 0,
      accepted: 0,
      told: 0,
      denied: 0,
      asked: false,
      root: "running",
      first: "",
    })

  action init = {
    nondet child = Bool.oneOf()
    nondet service = Bool.oneOf()
    start(child, service)
  }

  action createOutside = all {
    not(now.ended),
    now.refused < 2,
    take(CreateOutside, { ...now, refused: now.refused + 1 }),
  }

  action tellGuardian = all {
    now.guardian == "running",
    now.told < 2,
    take(TellGuardian, { ...now, told: now.told + 1 }),
  }

  // The child is there to see `/system` stop while the guardian is busy.
  action startWork = all {
    now.guardian == "running",
    now.children.keys().contains("child"),
    take(StartWork, { ...now, guardian: "busy" }),
  }

  action createChild(name: str): bool = all {
    now.guardian == "busy",
    not(now.children.keys().contains(name)),
    take(CreateChild({ name: name }), { ...now, children: now.children.put(name, "running") }),
  }

  action finishWork(fails: bool): bool = all {
    now.guardian == "busy",
    take(
      FinishWork({ fails: fails }),
      if (now.asked or fails) guardianStops(now) else { ...now, guardian: "running" }
    ),
  }

  action end(way: str): bool = all {
    not(now.ended),
    take(End({ way: way }), endsBy(now, way)),
  }

  // An ended system stays as it is.
  action idle = all { now.ended, take(Idle, now) }

  // The steps of a guardian that is never busy. A system that is driven by
  // hand does nothing else while a message is handled, so its replay takes
  // these.
  action stepAtRest = any {
    createOutside,
    tellGuardian,
    { nondet way = oneOf(ALL_WAYS) end(way) },
    idle,
  }

  action step = any {
    createOutside,
    tellGuardian,
    { nondet way = oneOf(ALL_WAYS) end(way) },
    idle,
    startWork,
    { nondet name = oneOf(Set("named", "unnamed")) createChild(name) },
    { nondet fails = Bool.oneOf() finishWork(fails) },
  }

  val neverAccepted = now.accepted == 0
  val neverDenied = now.denied == 0
  val endsWithTheGuardian = (now.guardian == "stopped") == now.ended
  val nothingRunsAfterTheEnd = now.ended implies and {
    now.children.keys().forall(name => now.children.get(name) == "stopped"),
    now.service != "running",
    now.systemStopped,
  }
  val childrenStopWithTheGuardian =
    now.guardian != "stopped" implies now.children.keys().forall(name => now.children.get(name) == "running")
  // An end that has begun waits for nothing but a busy guardian.
  val endWaitsOnlyForABusyGuardian =
    (now.asked or now.systemStopped or now.root != "running") implies (now.ended or now.guardian == "busy")
  val endsInOrder =
    now.ended implies now.stops == order(now.first, now.children.keys() != Set(), now.service != "none")
  val failsOnlyWithTheRoot = now.ended implies ((now.outcome == "failed") == (now.root == "failed"))
  val invariant = and {
    neverAccepted,
    neverDenied,
    endsWithTheGuardian,
    nothingRunsAfterTheEnd,
    childrenStopWithTheGuardian,
    endWaitsOnlyForABusyGuardian,
    endsInOrder,
    failsOnlyWithTheRoot,
  }

  run guardianStopsItselfTest =
    start(true, true)
      .then(createOutside)
      .then(tellGuardian)
      .then(end("stopGuardian"))
      .expect(now.ended and now.outcome == "ok" and now.refused == 1 and now.told == 1)
      .expect(now.stops == ["children", "guardian", "service"])

  run guardianTakesAPoisonPillTest =
    start(true, true)
      .then(end("poisonGuardian"))
      .expect(now.ended and now.outcome == "ok" and now.stops == ["children", "guardian", "service"])

  run guardianFailsTest =
    start(true, true)
      .then(tellGuardian)
      .then(end("failGuardian"))
      .expect(now.ended and now.outcome == "ok" and now.stops == ["children", "guardian", "service"])

  run terminateStopsTheGuardianTest =
    start(true, true)
      .then(createOutside)
      .then(createOutside)
      .then(end("terminate"))
      .expect(now.ended and now.refused == 2 and now.stops == ["children", "guardian", "service"])

  // `/` asks the guardian when `/system` has stopped, and the guardian its child.
  run endOfSystemReachesTheGuardianTest =
    start(true, true)
      .then({ nondet way = oneOf(SYSTEM_WAYS) end(way) })
      .expect(now.ended and now.outcome == "ok" and now.stops == ["service", "children", "guardian"])

  run endOfRootReachesTheGuardianTest =
    start(true, true)
      .then({ nondet way = oneOf(Set("stopRoot", "poisonRoot")) end(way) })
      .expect(now.ended and now.outcome == "ok" and now.stops == ["children", "guardian"])

  run killedRootFailsTheSystemTest =
    start(true, true)
      .then(end("killRoot"))
      .expect(now.ended and now.outcome == "failed" and now.stops == ["children", "guardian"])

  // Work that nobody has interrupted leaves the guardian as it was.
  run busyGuardianReturnsTest =
    start(true, false)
      .then(startWork)
      .then(createChild("unnamed"))
      .then(finishWork(false))
      .expect(now.guardian == "running" and now.children.get("unnamed") == "running")
      .then(tellGuardian)
      .expect(now.told == 1)

  run busyGuardianFailsTest =
    start(true, true)
      .then(startWork)
      .then(finishWork(true))
      .expect(now.ended and now.outcome == "ok" and now.stops == ["children", "guardian", "service"])

  // The guardian creates children until it is done with its message.
  run busyGuardianIsAskedToStopTest =
    start(true, true)
      .then(startWork)
      .then({ nondet way = oneOf(SYSTEM_WAYS.union(Set("stopRoot", "poisonRoot"))) end(way) })
      .expect(not(now.ended) and now.stops == ["service"] and now.children.get("child") == "running")
      .then(createChild("unnamed"))
      .then(createChild("named"))
      .then(finishWork(false))
      .expect(now.ended and now.outcome == "ok" and now.stops == ["service", "children", "guardian"])

  // `/` stops when `/system` has. A `Kill` that comes later does not reach it.
  run lateKillOfRootTest =
    start(true, true)
      .then(startWork)
      .then(end("stopSystem"))
      .then(end("killRoot"))
      .then(finishWork(false))
      .expect(now.ended and now.outcome == "ok")

  // --- Broken steps, for the negative controls. `step` takes none of them. ---

  // The end begins in this way and leaves a state that is wrong.
  action endWrongly(way: str, wrong: State): bool = take(End({ way: way }), wrong)

  // An outside creation is accepted, as without a guardian of the user.
  action acceptsOutsideCreation = take(CreateOutside, { ...now, accepted: now.accepted + 1 })

  // The guardian stops, and `/system` does not follow it.
  action keepsSystemRunning(way: str): bool = endWrongly(way, {
    ...endsBy(now, way),
    service: "running",
    systemStopped: false,
    ended: false,
    outcome: "",
    stops: ["children", "guardian"],
  })

  action reversesTheOrder(way: str): bool =
    endWrongly(way, { ...endsBy(now, way), stops: ["service", "guardian", "children"] })

  // The end begins at `/system`, and its actor still stops last.
  action stopsSystemLast(way: str): bool =
    endWrongly(way, { ...endsBy(now, way), stops: ["children", "guardian", "service"] })

  // The system fails although nobody has killed `/`.
  action failsTheRoot(way: str): bool = endWrongly(way, { ...endsBy(now, way), outcome: "failed" })

  action losesTheFailureOfTheRoot = endWrongly("killRoot", { ...endsBy(now, "killRoot"), outcome: "ok" })

  // `/` stops the child and leaves the guardian out. So the guardian runs on,
  // and the system never ends (#2686).
  action leavesTheGuardianOut(way: str): bool = endWrongly(way, {
    ...endsBy(now, way),
    guardian: "running",
    ended: false,
    outcome: "",
    stops: if (SYSTEM_WAYS.contains(way)) ["service", "children"] else ["children"],
  })

  // One broken step, of a system that has everything to stop.
  action initComplete = start(true, true)
  action brokenStep = any {
    acceptsOutsideCreation,
    { nondet way = oneOf(USER_WAYS) keepsSystemRunning(way) },
    { nondet way = oneOf(USER_WAYS) reversesTheOrder(way) },
    { nondet way = oneOf(SYSTEM_WAYS) stopsSystemLast(way) },
    { nondet way = oneOf(ALL_WAYS.exclude(Set("killRoot"))) failsTheRoot(way) },
    losesTheFailureOfTheRoot,
    { nondet way = oneOf(SYSTEM_WAYS.union(ROOT_WAYS)) leavesTheGuardianOut(way) },
  }

  run bugAcceptsOutsideCreationTest =
    initComplete
      .then(acceptsOutsideCreation)
      .expect(not(neverAccepted) and not(invariant))

  run bugGuardianEndKeepsSystemRunningTest =
    initComplete
      .then({ nondet way = oneOf(USER_WAYS) keepsSystemRunning(way) })
      .expect(not(endsWithTheGuardian) and not(invariant))

  run bugReversedEndOrderTest =
    initComplete
      .then({ nondet way = oneOf(USER_WAYS) reversesTheOrder(way) })
      .expect(not(endsInOrder) and not(invariant))

  run bugSystemStopsLastTest =
    initComplete
      .then({ nondet way = oneOf(SYSTEM_WAYS) stopsSystemLast(way) })
      .expect(not(endsInOrder) and not(invariant))

  run bugRootGuardianFailsTest =
    initComplete
      .then({ nondet way = oneOf(ALL_WAYS.exclude(Set("killRoot"))) failsTheRoot(way) })
      .expect(not(failsOnlyWithTheRoot) and not(invariant))

  run bugRootFailureIsLostTest =
    initComplete
      .then(losesTheFailureOfTheRoot)
      .expect(not(failsOnlyWithTheRoot) and not(invariant))

  run bugGuardianIsLeftOutTest =
    initComplete
      .then({ nondet way = oneOf(SYSTEM_WAYS.union(ROOT_WAYS)) leavesTheGuardianOut(way) })
      .expect(not(endWaitsOnlyForABusyGuardian) and not(invariant))

  // The same with a busy guardian. Its child stops under it (#2686).
  run bugBusyGuardianIsLeftOutTest =
    initComplete
      .then(startWork)
      .then(endWrongly("stopSystem", {
        ...endsBy(now, "stopSystem"),
        children: Map("child" -> "stopped"),
        stops: ["service", "children"],
      }))
      .expect(not(childrenStopWithTheGuardian) and not(invariant))

  // A guardian that is asked to stop while it is busy gets no child without a
  // name any more (#2686).
  run bugBusyGuardianGetsNoChildTest =
    initComplete
      .then(startWork)
      .then(end("poisonSystem"))
      .then(take(CreateChild({ name: "unnamed" }), { ...now, denied: now.denied + 1 }))
      .expect(not(neverDenied) and not(invariant))

  // `/` takes a `Kill` although it has stopped with `/system` (#2686). The
  // failure shows when the system ends.
  run bugBusyGuardianAndLateKillTest =
    initComplete
      .then(startWork)
      .then(end("stopSystem"))
      .then(end("killRoot"))
      .then(take(FinishWork({ fails: false }), { ...guardianStops(now), outcome: "failed" }))
      .expect(not(failsOnlyWithTheRoot) and not(invariant))
}
