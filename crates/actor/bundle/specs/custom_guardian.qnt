// spec-kind: interface
// A system whose `/user` is a guardian that the user has written (#734), and
// how it ends.
//
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/actor:
// - `ActorSystemImpl` takes `guardianProps` (`ActorSystem.scala:827-834`), and
//   `/user` is an actor of these props, a child of `/`
//   (`ActorRefProvider.scala:565-591`). A top-level actor from outside is
//   refused, whatever else holds (`ActorSystem.scala:944-967`).
// - `/system` watches `/user`, and `/` watches `/system`. Each stops after the
//   one that it watches (`ActorRefProvider.scala:327`, `:346-377`, `:620-627`).
// - An actor that stops asks each of its children to stop and waits for them
//   (`dungeon/FaultHandling.scala:180-212`).
// - `/` stops a `/user` that fails (`ActorRefProvider.scala:525-529`), and then
//   the system does not end with a failure.
//
// Not modelled: an end that begins at `/system` or `/`, and a guardian that is
// busy with a message meanwhile (both come with #2686), the events of a failure,
// the dead letters, and the hooks of `/system`.
module custom_guardian {
  // What happens at a step, for the replay (`mbt::actionTaken` as a sum type).
  type Input =
    // The system starts. The guardian may have a child, and `/system` an actor.
    | Start({ child: bool, service: bool })
    // Somebody outside asks for a top-level actor.
    | CreateOutside
    // The guardian takes a message and returns from it at once.
    | TellGuardian
    // Somebody ends the system in this way.
    | End({ way: str })
    | Idle

  type State = {
    // "running" or "stopped".
    guardian: str,
    // Each child of the guardian: "running" or "stopped".
    children: str -> str,
    // The actor of `/system`: "none", "running" or "stopped".
    service: str,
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
  }

  var now: State
  var input: Input

  // The guardian stops itself, takes a `PoisonPill` or fails, or somebody asks
  // the system to terminate.
  pure val USER_WAYS = Set("stopGuardian", "poisonGuardian", "failGuardian", "terminate")

  pure def stopped(actor: str): str = if (actor == "running") "stopped" else actor

  // The post stops of a system that has ended.
  pure def order(children: bool, service: bool): List[str] = {
    val ofUser = if (children) ["children", "guardian"] else ["guardian"]
    if (service) ofUser.append("service") else ofUser
  }

  // The guardian stops after its children, and the system ends.
  pure def guardianStops(s: State): State = {
    ...s,
    guardian: "stopped",
    children: s.children.keys().mapBy(name => "stopped"),
    service: stopped(s.service),
    ended: true,
    outcome: "ok",
    stops: order(s.children.keys() != Set(), s.service != "none"),
  }

  action take(taken: Input, state: State): bool = all { input' = taken, now' = state }

  action start(child: bool, service: bool): bool =
    take(Start({ child: child, service: service }), {
      guardian: "running",
      children: if (child) Map("child" -> "running") else Map(),
      service: if (service) "running" else "none",
      ended: false,
      outcome: "",
      stops: [],
      refused: 0,
      accepted: 0,
      told: 0,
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

  action end(way: str): bool = all {
    not(now.ended),
    take(End({ way: way }), guardianStops(now)),
  }

  // An ended system stays as it is.
  action idle = all { now.ended, take(Idle, now) }

  action step = any {
    createOutside,
    tellGuardian,
    { nondet way = oneOf(USER_WAYS) end(way) },
    idle,
  }

  val neverAccepted = now.accepted == 0
  val endsWithTheGuardian = (now.guardian == "stopped") == now.ended
  val endsInOrder =
    now.ended implies now.stops == order(now.children.keys() != Set(), now.service != "none")
  val rootNeverFails = now.outcome != "failed"
  val invariant = and {
    neverAccepted,
    endsWithTheGuardian,
    endsInOrder,
    rootNeverFails,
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

  // --- Broken steps, for the negative controls. `step` takes none of them. ---

  // The end begins in this way and leaves a state that is wrong.
  action endWrongly(way: str, wrong: State): bool = take(End({ way: way }), wrong)

  // An outside creation is accepted, as without a guardian of the user.
  action acceptsOutsideCreation = take(CreateOutside, { ...now, accepted: now.accepted + 1 })

  // The guardian stops, and `/system` does not follow it.
  action keepsSystemRunning(way: str): bool = endWrongly(way, {
    ...guardianStops(now),
    service: "running",
    ended: false,
    outcome: "",
    stops: ["children", "guardian"],
  })

  action reversesTheOrder(way: str): bool =
    endWrongly(way, { ...guardianStops(now), stops: ["service", "guardian", "children"] })

  action failsTheRoot(way: str): bool = endWrongly(way, { ...guardianStops(now), outcome: "failed" })

  // One broken step, of a system that has everything to stop.
  action initComplete = start(true, true)
  action brokenStep = any {
    acceptsOutsideCreation,
    { nondet way = oneOf(USER_WAYS) keepsSystemRunning(way) },
    { nondet way = oneOf(USER_WAYS) reversesTheOrder(way) },
    { nondet way = oneOf(USER_WAYS) failsTheRoot(way) },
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

  run bugRootGuardianFailsTest =
    initComplete
      .then({ nondet way = oneOf(USER_WAYS) failsTheRoot(way) })
      .expect(not(rootNeverFails) and not(invariant))
}
