// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// What a supervisor publishes for its decision, what cause an escalated
// failure carries, and when the strategy of /user hears that a top-level
// actor ended (#395, #396 and #398, all fixed by #631; #891).
//
// Pekko v2.0.0:
// - SupervisorStrategy.handleFailure (actor/FaultHandling.scala:365-389)
//   calls logFailure for every directive, and logFailure
//   (actor/FaultHandling.scala:404-422) publishes nothing for Escalate:
//   an Error with the child as source for Restart and Stop, a Warning for
//   Resume. A decider that throws never reaches logFailure.
// - For Escalate, handleFailure returns false and the parent rethrows the
//   child's cause unwrapped (dungeon/FaultHandling.scala:305-317,
//   actor/FaultHandling.scala:355-356), so the parent fails with the
//   child's cause. A decider that throws fails the parent with what it threw.
// - A top-level actor's end reaches /user as ChildTerminated, and
//   handleChildTerminated runs /user's strategy hook while /user has an
//   instance (dungeon/FaultHandling.scala:327-340), during its own stop too.
// - The strategy of the root guardian logs "guardian failed, shutting down
//   system" for a failure of /user and stops it (ActorRefProvider.scala:
//   525-529); its logFailure for that Stop is an Error with /user as source.
//
// The tree is /user, the top-level actor p, and p's child c. An input is
// one of: c or p fails in its receive, p is stopped, /user or p starts its
// child again. Each failure carries the answers of the deciders it reaches:
// p's for c, and /user's for p. DPanic is a decider that throws. Every
// decision of one failure happens before the next input.
//
// The mutants of scripts/quint_fixtures/escalate_supervision.py are the
// implementation before #631, each a body of one helper below:
//   publish_before_escalate : a decider that escalates, or throws, first
//                             publishes the child's failure (#395).
//   no_user_hook            : the hook of /user's strategy never runs, since
//                             /user had no cell (#396).
//   wrap_escalated_cause    : the escalating actor fails with a cause of its
//                             own instead of the child's (#398; with no
//                             Escalate, the decider's panic was the cause).
// They are not modes of this module: a branch on a mode in the step made
// Apalache about three times slower at 3 steps and five at 5 (#1764).
module escalate_supervision {
  type Answer = DRestart | DStop | DResume | DEscalate | DPanic

  // level: "error" or "warning". source: "c", "p", "user" (/user) or
  // "provider" (LocalActorRefProvider). cause: the failure it reports, named
  // by who raised it: "c" and "p" for a receive, "pDecider" and
  // "userDecider" for a decider that threw, "guardian" for the provider's
  // own text, "pWrap" and "userWrap" for a cause an escalation made up.
  type Event = { level: str, source: str, cause: str }
  // What the replay reads from the system after each input.
  type Observation = { pAlive: bool, cAlive: bool, userDown: bool, events: List[Event], hooks: List[str] }
  type Ghost = {
    // The causes some receive or decider raised.
    raised: Set[str],
    // The Resume, Restart and Stop decisions, the root guardian's Stop of
    // /user among them.
    localDecisions: int,
    guardianFailures: int,
    topLevelEnds: int,
    failures: int,
    spawns: int,
  }

  pure val MaxFailures = 5
  pure val MaxSpawns = 3

  var observed: Observation
  var ghost: Ghost

  type World = { o: Observation, g: Ghost }

  // ---- helpers -----------------------------------------------------------

  pure def publish(x: World, level: str, source: str, cause: str): World =
    { ...x, o: { ...x.o, events: x.o.events.append({ level: level, source: source, cause: cause }) } }

  pure def raise(x: World, cause: str): World = { ...x, g: { ...x.g, raised: x.g.raised.union(Set(cause)) } }

  // logFailure for a local decision.
  pure def logged(x: World, level: str, child: str, cause: str): World =
    { ...publish(x, level, child, cause), g: { ...x.g, localDecisions: x.g.localDecisions + 1 } }

  // A decider that escalates or throws publishes nothing (#395).
  pure def beforeEscalation(x: World, child: str, cause: str): World = x

  // The cause the escalating actor fails with (#398).
  pure def escalatedCause(escalator: str, cause: str): str = cause

  // p ends with c, and /user's hook runs for p (#396).
  pure def endTopLevel(x: World): World = {
    val ended = { ...x, o: { ...x.o, pAlive: false, cAlive: false }, g: { ...x.g, topLevelEnds: x.g.topLevelEnds + 1 } }
    { ...ended, o: { ...ended.o, hooks: ended.o.hooks.append("p") } }
  }

  // /user fails: the root guardian logs it and stops /user, which stops p.
  pure def userFails(x: World, cause: str): World = {
    val told = { ...publish(x, "error", "provider", "guardian"), g: { ...x.g, guardianFailures: x.g.guardianFailures + 1 } }
    val stopped = logged(told, "error", "user", cause)
    endTopLevel({ ...stopped, o: { ...stopped.o, userDown: true } })
  }

  // /user decides p's failure. A restart of p stops c in the default
  // preRestart; a resume resumes c with it.
  pure def userDecides(x: World, cause: str, ud: Answer): World = match ud {
    | DRestart => { val y = logged(x, "error", "p", cause); { ...y, o: { ...y.o, cAlive: false } } }
    | DStop => endTopLevel(logged(x, "error", "p", cause))
    | DResume => logged(x, "warning", "p", cause)
    | DEscalate => {
      val y = beforeEscalation(x, "p", cause)
      userFails(y, escalatedCause("user", cause))
    }
    | DPanic => userFails(raise(beforeEscalation(x, "p", cause), "userDecider"), "userDecider")
  }

  // p decides c's failure; an escalation fails p, and /user decides.
  pure def pDecides(x: World, pd: Answer, ud: Answer): World = match pd {
    | DRestart => logged(x, "error", "c", "c")
    | DStop => { val y = logged(x, "error", "c", "c"); { ...y, o: { ...y.o, cAlive: false } } }
    | DResume => logged(x, "warning", "c", "c")
    | DEscalate => userDecides(beforeEscalation(x, "c", "c"), escalatedCause("p", "c"), ud)
    | DPanic => userDecides(raise(beforeEscalation(x, "c", "c"), "pDecider"), "pDecider", ud)
  }

  pure def countFailure(x: World): World = { ...x, g: { ...x.g, failures: x.g.failures + 1 } }
  pure def countSpawn(x: World): World = { ...x, g: { ...x.g, spawns: x.g.spawns + 1 } }

  action setWorld(x: World): bool = all { observed' = x.o, ghost' = x.g }

  val world: World = { o: observed, g: ghost }
  val running: bool = not(observed.userDown)

  // ---- inputs -------------------------------------------------------------

  // c's receive throws.
  action failC(pd: Answer, ud: Answer): bool = all {
    running, observed.cAlive, ghost.failures < MaxFailures,
    setWorld(pDecides(raise(countFailure(world), "c"), pd, ud)),
  }

  // p's receive throws.
  action failP(ud: Answer): bool = all {
    running, observed.pAlive, ghost.failures < MaxFailures,
    setWorld(userDecides(raise(countFailure(world), "p"), "p", ud)),
  }

  // system.stop(p).
  action stopP: bool = all {
    running, observed.pAlive,
    setWorld(endTopLevel(world)),
  }

  // /user starts p again under its freed name.
  action spawnP: bool = all {
    running, not(observed.pAlive), ghost.spawns < MaxSpawns,
    setWorld({ ...countSpawn(world), o: { ...world.o, pAlive: true } }),
  }

  // p starts c again.
  action spawnC: bool = all {
    running, observed.pAlive, not(observed.cAlive), ghost.spawns < MaxSpawns,
    setWorld({ ...countSpawn(world), o: { ...world.o, cAlive: true } }),
  }

  action init = all {
    observed' = { pAlive: true, cAlive: true, userDown: false, events: [], hooks: [] },
    ghost' = { raised: Set(), localDecisions: 0, guardianFailures: 0, topLevelEnds: 0, failures: 0, spawns: 0 },
  }

  pure val ANSWERS = Set(DRestart, DStop, DResume, DEscalate, DPanic)

  action step = {
    nondet pd = ANSWERS.oneOf()
    nondet ud = ANSWERS.oneOf()
    any { failC(pd, ud), failP(ud), stopP, spawnP, spawnC }
  }

  // ---- invariants -----------------------------------------------------------

  // #395: one event per local decision, two per failure of /user.
  val onlyLocalDecisionsPublish =
    observed.events.length() == ghost.localDecisions + ghost.guardianFailures
  // #396: every end of a top-level actor runs /user's hook once.
  val everyTopLevelEndRunsTheHook = observed.hooks.length() == ghost.topLevelEnds
  // #398: an event reports only a cause something raised.
  val everyCauseWasRaised =
    observed.events.foldl(true, (ok, e) => ok and (e.cause == "guardian" or ghost.raised.contains(e.cause)))
  val treeIsConsistent =
    (observed.cAlive implies observed.pAlive) and (observed.userDown implies not(observed.pAlive))

  val invariant = onlyLocalDecisionsPublish and everyTopLevelEndRunsTheHook and everyCauseWasRaised and treeIsConsistent

  // ---- runs ---------------------------------------------------------------

  pure def ev(level: str, source: str, cause: str): Event = { level: level, source: source, cause: cause }

  // #395: an escalation, and a decider that throws, publish nothing where
  // they are decided; the decision above publishes the failure once.
  run escalationIsPublishedOnlyWhereItIsDecidedTest =
    init
      .then(failC(DEscalate, DRestart))
      .expect(invariant and observed.events == [ev("error", "p", "c")] and observed.pAlive and not(observed.cAlive))
      .then(spawnC)
      .then(failC(DPanic, DResume))
      .expect(invariant and observed.events == [ev("error", "p", "c"), ev("warning", "p", "pDecider")]
        and observed.cAlive)
      .then(failC(DRestart, DRestart))
      .then(failC(DResume, DRestart))
      .then(failC(DStop, DRestart))
      .expect(invariant and observed.events.length() == 5 and observed.events[4] == ev("error", "c", "c")
        and observed.pAlive and not(observed.cAlive) and observed.hooks == [])

  // #398: the escalated failure keeps c's cause up to /user and past it.
  run anEscalatedFailureKeepsTheChildsCauseTest =
    init
      .then(failC(DEscalate, DStop))
      .expect(invariant and observed.events == [ev("error", "p", "c")] and observed.hooks == ["p"])
      .then(spawnP)
      .then(spawnC)
      .then(failC(DEscalate, DEscalate))
      .expect(invariant and observed.userDown and observed.hooks == ["p", "p"] and observed.events ==
        [ev("error", "p", "c"), ev("error", "provider", "guardian"), ev("error", "user", "c")])

  // #396: /user's hook runs for a stop, a supervision stop and a stop of
  // /user itself.
  run theUserHookRunsForEveryTopLevelEndTest =
    init
      .then(stopP)
      .expect(invariant and observed.hooks == ["p"] and observed.events == [])
      .then(spawnP)
      .then(failP(DStop))
      .expect(invariant and observed.hooks == ["p", "p"] and observed.events == [ev("error", "p", "p")])
      .then(spawnP)
      .then(spawnC)
      .then(failP(DRestart))
      .expect(invariant and observed.pAlive and not(observed.cAlive) and observed.hooks == ["p", "p"])
      .then(failP(DEscalate))
      .expect(invariant and observed.userDown and observed.hooks == ["p", "p", "p"] and observed.events ==
        [ev("error", "p", "p"), ev("error", "p", "p"), ev("error", "provider", "guardian"), ev("error", "user", "p")])

  // A decider of /user that throws fails /user with its own cause.
  run aThrowingUserDeciderStopsTheUserGuardianTest =
    init
      .then(failC(DPanic, DPanic))
      .expect(invariant and observed.userDown and observed.hooks == ["p"] and observed.events ==
        [ev("error", "provider", "guardian"), ev("error", "user", "userDecider")])
}
