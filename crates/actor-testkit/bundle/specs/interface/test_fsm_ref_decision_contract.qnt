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

// Issue #1756: a `TestFsmRef` whose machine has failed, while its parent's
// decision is pending or queued and while a stop or restart waits for the
// machine's one child. The state is what the test can observe of the
// instance Pekko's `underlyingActor` returns, not the executor's tables.
//
// Pekko v2.0.0 keeps the failed instance in the actor field until
// `finishTerminate` clears it or `finishRecreate` replaces it:
// `clearActorFields` clears only the current message and the behaviour
// stack (ActorCell.scala:737-745, dungeon/FaultHandling.scala:92-117,
// 247-286), and `TestActorRef.underlyingActor` returns the field while the
// mailbox is open (TestActorRef.scala:124-133). `setState`,
// `startSingleTimer` and `cancelTimer` act on it from the test's thread
// (TestFSMRef.scala:66-95) and need no turn of the parent or of the child.
// A restart runs `preRestart` first, whose `postStop` ends the named timers
// (Actor.scala:627-633, FSM.scala:924-947), and a `setState` still moves
// the instance it keeps (FSM.scala:886-899).
//
// The wait exists only while the child stops on another dispatcher. A
// child on the calling-thread dispatcher, which `TestFsmRef` gives its
// machines, stops inside the `Terminate` it is sent, so the stop or the
// restart ends within the decision (CallingThreadDispatcher.scala:223-282).
//
// `decide` is the parent's decision together with the machine's handling
// of it, which Pekko runs as one dispatch on the calling-thread dispatcher.
// `queueDecision` and `receiveDecision` let the replay pause between the
// parent's send and the machine's turn.
// `childStops` is the end of the wait.
module test_fsm_ref_decision {
  type Machine = {
    phase: str,
    generation: int,
    childStopped: bool,
    state: int,
    dataGen: int,
    named: bool,
    other: bool,
  }
  // What the test reads through `state_name`, `state_data`,
  // `is_timer_active("named")` and `is_timer_active("other")`; a stopped
  // machine reads as nothing.
  type Observed = { readable: bool, state: int, dataGen: int, named: bool, other: bool }

  pure val Directives = Set("resume", "restart", "stop")
  pure val ChildKinds = Set("plain", "callingThread")
  pure val Targets = Set(1, 2)
  pure val Unreadable: Observed = { readable: false, state: 0, dataGen: 0, named: false, other: false }

  var directive: str
  var childKind: str
  var machine: Machine
  var decisions: int
  var observed: Observed
  var lastCall: str

  pure def view(m: Machine): Observed =
    if (m.phase == "stopped") Unreadable
    else { readable: true, state: m.state, dataGen: m.dataGen, named: m.named, other: m.other }

  // The instance a restart builds: the start state, no timers.
  pure def rebuilt(m: Machine): Machine =
    { ...m, phase: "running", generation: m.generation + 1, childStopped: true, state: 1, dataGen: m.generation + 1,
      named: false, other: false }

  // The fixture of `WaitingDecision`: the machine stands in state 2 with
  // the named timer, has failed, and its parent has not decided.
  action initWith(d: str, k: str): bool = all {
    directive' = d,
    childKind' = k,
    val m = { phase: "held", generation: 1, childStopped: false, state: 2, dataGen: 1, named: true, other: false }
    all { machine' = m, observed' = view(m) },
    decisions' = 0,
    lastCall' = "none",
  }

  action init = {
    nondet d = Directives.oneOf()
    nondet k = ChildKinds.oneOf()
    initWith(d, k)
  }

  action moveTo(m: Machine, call: str): bool = all {
    machine' = m,
    observed' = view(m),
    lastCall' = call,
    directive' = directive,
    childKind' = childKind,
  }

  pure def afterDecision(m: Machine, d: str, k: str): Machine = {
    val waits = k == "plain"
    if (d == "resume") { ...m, phase: "running" }
    else if (d == "stop")
      if (waits) { ...m, phase: "stopWait" } else { ...m, phase: "stopped", childStopped: true }
    else if (waits) { ...m, phase: "restartWait", named: false, other: false }
    else rebuilt(m)
  }

  action decide: bool = all {
    machine.phase == "held",
    decisions' = decisions + 1,
    moveTo(afterDecision(machine, directive, childKind), "none"),
  }

  action queueDecision: bool = all {
    machine.phase == "held",
    decisions' = decisions + 1,
    moveTo({ ...machine, phase: "decisionQueued" }, "none"),
  }

  action receiveDecision: bool = all {
    machine.phase == "decisionQueued",
    decisions' = decisions,
    moveTo(afterDecision(machine, directive, childKind), "none"),
  }

  action childStops: bool = all {
    machine.phase == "stopWait" or machine.phase == "restartWait",
    decisions' = decisions,
    val after = if (machine.phase == "stopWait") { ...machine, phase: "stopped", childStopped: true } else rebuilt(machine)
    moveTo(after, "none"),
  }

  // A call from the test: it takes effect on the instance the actor field
  // holds, or panics with `underlying actor is terminated` once stopped.
  action call(change: Machine => Machine): bool = all {
    decisions' = decisions,
    if (machine.phase == "stopped") moveTo(machine, "terminated") else moveTo(change(machine), "applied"),
  }

  action setState(target: int): bool = call(m => { ...m, state: target })
  action startTimer: bool = call(m => { ...m, other: true })
  action cancelTimer: bool = call(m => { ...m, named: false })

  action setStateStep = {
    nondet target = Targets.oneOf()
    setState(target)
  }

  action step = any { decide, childStops, setStateStep, startTimer, cancelTimer }

  // D1: the parent decides at most once.
  val decidesOnce = decisions <= 1
  // D2: while the decision is pending, no turn of the parent has run.
  val heldBeforeDecision = machine.phase == "held" iff decisions == 0
  // D3: only a child on another dispatcher is waited for, and a waited-for
  // child has not stopped.
  val waitsOnlyForAPlainChild =
    (machine.phase == "stopWait" or machine.phase == "restartWait") implies (childKind == "plain" and not(machine.childStopped))
  // D4: a stopped machine reads as nothing; any other is readable.
  val readableUnlessStopped = observed.readable iff machine.phase != "stopped"
  // D5: a restart's wait has already ended the named timers.
  val restartWaitHasNoNamedTimer = machine.phase == "restartWait" implies not(machine.named)
  // D6: at most one new instance.
  val atMostOneRestart = machine.generation <= 2
  val queuedDecisionKeepsTheFailedInstance =
    machine.phase == "decisionQueued" implies (decisions == 1 and machine.generation == 1 and not(machine.childStopped))

  val invariant = decidesOnce
    and heldBeforeDecision
    and waitsOnlyForAPlainChild
    and readableUnlessStopped
    and restartWaitHasNoNamedTimer
    and atMostOneRestart
    and queuedDecisionKeepsTheFailedInstance

  // ---- Runs. ----

  // C1: a set_state while a stop waits for a plain child moves the retained
  // instance without stopping the child; after the wait it is terminated.
  run setStateWhileAStopWaitsMovesTheRetainedInstanceTest =
    initWith("stop", "plain")
      .then(decide)
      .then(setState(1))
      .expect(lastCall == "applied" and observed == { readable: true, state: 1, dataGen: 1, named: true, other: false }
        and not(machine.childStopped) and decisions == 1 and invariant)
      .then(childStops)
      .then(setState(1))
      .expect(lastCall == "terminated" and not(observed.readable) and invariant)

  // C1, C3: a set_state while a restart waits for a plain child moves the
  // retained instance, which reads without its named timer; the restart
  // then replaces it.
  run setStateWhileARestartWaitsMovesTheRetainedInstanceTest =
    initWith("restart", "plain")
      .then(decide)
      .expect(observed == { readable: true, state: 2, dataGen: 1, named: false, other: false } and invariant)
      .then(setState(1))
      .expect(observed == { readable: true, state: 1, dataGen: 1, named: false, other: false }
        and not(machine.childStopped) and invariant)
      .then(childStops)
      .expect(observed == { readable: true, state: 1, dataGen: 2, named: false, other: false } and invariant)

  // Timer calls while a plain child is waited for act on the retained
  // instance; after a restart the new instance has no timers.
  run timerCallsWhileWaitingActOnTheRetainedInstanceTest =
    initWith("restart", "plain")
      .then(decide)
      .then(startTimer)
      .expect(observed.other and not(observed.named) and not(machine.childStopped) and invariant)
      .then(childStops)
      .expect(not(observed.other) and observed.dataGen == 2 and invariant)
      .then(startTimer)
      .expect(observed.other and invariant)

  // C2: with a calling-thread child the stop has ended within the decision,
  // so a timer call finds the stopped machine.
  run timerCallAfterACallingThreadStopIsTerminatedTest =
    initWith("stop", "callingThread")
      .then(decide)
      .expect(machine.childStopped and not(observed.readable) and invariant)
      .then(startTimer)
      .expect(lastCall == "terminated" and invariant)
      .then(cancelTimer)
      .expect(lastCall == "terminated" and invariant)

  // C2: with a calling-thread child the restart has ended within the
  // decision, so calls act on the new instance.
  run callsAfterACallingThreadRestartActOnTheNewInstanceTest =
    initWith("restart", "callingThread")
      .then(decide)
      .expect(machine.childStopped and observed == { readable: true, state: 1, dataGen: 2, named: false, other: false }
        and invariant)
      .then(startTimer)
      .expect(observed.other and observed.dataGen == 2 and invariant)
      .then(childStops)
      .fail()

  // While the decision is pending the calls act on the failed instance and
  // the parent has not decided; a resume keeps that instance.
  run heldCallsAndResumeKeepTheFailedInstanceTest =
    initWith("resume", "plain")
      .then(setState(1))
      .then(cancelTimer)
      .expect(observed == { readable: true, state: 1, dataGen: 1, named: false, other: false } and decisions == 0
        and invariant)
      .then(decide)
      .expect(observed == { readable: true, state: 1, dataGen: 1, named: false, other: false } and decisions == 1
        and not(machine.childStopped) and invariant)
      .then(childStops)
      .fail()

  run queuedRestartLetsDirectCallsFinishTest =
    initWith("restart", "callingThread")
      .then(setState(1))
      .expect(machine.phase == "held" and observed.state == 1 and observed.dataGen == 1 and invariant)
      .then(startTimer)
      .expect(machine.phase == "held" and observed.other and invariant)
      .then(cancelTimer)
      .expect(machine.phase == "held" and not(observed.named) and observed.other and invariant)
      .then(decide)
      .expect(machine.childStopped and observed == { readable: true, state: 1, dataGen: 2, named: false, other: false }
        and invariant)
}
