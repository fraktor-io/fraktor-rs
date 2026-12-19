// spec-kind: interface
// A system created with a guardian of its own (#734), from Pekko v2.0.0:
// `ActorSystemImpl` takes `guardianProps` (`ActorSystem.scala:827-834`) and
// `LocalActorRefProvider.guardian` makes `/user` an actor of those props,
// below the root guardian (`ActorRefProvider.scala:565-591`).
//
// The guardian runs with one child, and `/system` holds one actor of its own
// (`systemActorOf`, `ActorSystem.scala:941-942`). A top-level actor created
// from outside is refused (`ActorSystem.scala:944-967`), whatever else holds.
// The guardian ends by stopping itself, by a PoisonPill, by a failure (the
// root guardian stops a failed child, `ActorRefProvider.scala:525-529`), or
// by `terminate`. `/system` watches `/user` and starts the end of the system
// once it has terminated (`ActorRefProvider.scala:346-357`, `:620-627`), so
// every end stops the child, then the guardian, then the actor of `/system`,
// and the system ends without a failure of the root guardian.
module custom_guardian {
  var guardian: str
  var child: str
  var service: str
  var ended: bool
  var outcome: str
  // The post stops, in order.
  var log: List[str]
  // The top-level creations from outside that were refused.
  var refused: int
  // The top-level creations from outside that were accepted.
  var accepted: int
  // The messages the guardian took.
  var told: int

  action init = all {
    guardian' = "running",
    child' = "running",
    service' = "running",
    ended' = false,
    outcome' = "",
    log' = [],
    refused' = 0,
    accepted' = 0,
    told' = 0,
  }

  action unchangedLife = all {
    guardian' = guardian, child' = child, service' = service, ended' = ended, outcome' = outcome, log' = log,
  }

  // The end every request leads to: the guardian stops after its child, and
  // `/system` follows once `/user` has terminated.
  action endSystem = all {
    guardian' = "stopped",
    child' = "stopped",
    service' = "stopped",
    ended' = true,
    outcome' = "ok",
    log' = ["child", "guardian", "service"],
  }

  action createOutside = all {
    not(ended),
    refused < 2,
    refused' = refused + 1,
    accepted' = accepted,
    told' = told,
    unchangedLife,
  }

  action tellGuardian = all {
    not(ended),
    told < 2,
    told' = told + 1,
    refused' = refused, accepted' = accepted,
    unchangedLife,
  }

  action stopGuardian = all { not(ended), endSystem, refused' = refused, accepted' = accepted, told' = told }

  action poisonGuardian = all { not(ended), endSystem, refused' = refused, accepted' = accepted, told' = told }

  action failGuardian = all { not(ended), endSystem, refused' = refused, accepted' = accepted, told' = told }

  action terminate = all { not(ended), endSystem, refused' = refused, accepted' = accepted, told' = told }

  // An ended system stays as it is.
  action idle = all { ended, refused' = refused, accepted' = accepted, told' = told, unchangedLife }

  action step = any { createOutside, tellGuardian, stopGuardian, poisonGuardian, failGuardian, terminate, idle }

  val neverAccepted = accepted == 0
  val endsInOrder = ended implies log == ["child", "guardian", "service"]
  val endsWithTheGuardian = (guardian == "stopped") == ended
  val rootNeverFails = outcome != "failed"
  val invariant = neverAccepted and endsInOrder and endsWithTheGuardian and rootNeverFails

  run guardianStopsItselfTest =
    init
      .then(createOutside)
      .then(tellGuardian)
      .then(stopGuardian)
      .expect(ended and outcome == "ok" and refused == 1 and told == 1 and log == ["child", "guardian", "service"])

  run guardianTakesAPoisonPillTest =
    init
      .then(poisonGuardian)
      .expect(ended and log == ["child", "guardian", "service"])

  run guardianFailsTest =
    init
      .then(tellGuardian)
      .then(failGuardian)
      .expect(ended and outcome == "ok" and log == ["child", "guardian", "service"])

  run terminateStopsTheGuardianTest =
    init
      .then(createOutside)
      .then(createOutside)
      .then(terminate)
      .expect(ended and refused == 2 and log == ["child", "guardian", "service"])

  // --- Negative controls (broken actions outside `step` must violate `invariant`) ---

  action createOutsideBugAccepts = all {
    not(ended),
    refused' = refused,
    accepted' = accepted + 1,
    told' = told,
    unchangedLife,
  }

  action endSystemBroken(nextOutcome: str, nextLog: List[str]): bool = all {
    not(ended),
    guardian' = "stopped",
    child' = "stopped",
    service' = "stopped",
    ended' = true,
    outcome' = nextOutcome,
    log' = nextLog,
    refused' = refused,
    accepted' = accepted,
    told' = told,
  }

  action stopGuardianBugKeepsSystemRunning = all {
    not(ended),
    guardian' = "stopped",
    child' = "stopped",
    service' = service,
    ended' = ended,
    outcome' = outcome,
    log' = ["child", "guardian"],
    refused' = refused,
    accepted' = accepted,
    told' = told,
  }

  run bugAcceptsOutsideCreationTest =
    init
      .then(createOutsideBugAccepts)
      .expect(accepted == 1 and not(neverAccepted) and not(invariant))

  run bugReversedEndOrderTest =
    init
      .then(endSystemBroken("ok", ["service", "guardian", "child"]))
      .expect(ended and not(endsInOrder) and not(invariant))

  run bugGuardianEndKeepsSystemRunningTest =
    init
      .then(stopGuardianBugKeepsSystemRunning)
      .expect(not(ended) and not(endsWithTheGuardian) and not(invariant))

  run bugRootGuardianFailsTest =
    init
      .then(endSystemBroken("failed", ["child", "guardian", "service"]))
      .expect(ended and not(rootNeverFails) and not(invariant))
}
