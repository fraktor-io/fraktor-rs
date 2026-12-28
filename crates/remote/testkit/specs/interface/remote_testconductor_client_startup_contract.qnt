// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The startup of one client of a multi-node test, as the test that calls `startClient` sees it: the
// client looks for the controller, says hello, and waits until all participants are there. It gives up
// when no controller can be reached, when either wait takes too long, and when its name is taken.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:38-65, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:94-101, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:159-386
// impl: multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:351-427, multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:475-505
// spec: no counterpart.
// Differences: none.
//
// The node `a` has the controller and is a participant itself. The model follows the client of the node
// `b`. The node `c` joins with its own name, or with that of `b`.
//
// One step of `later` is the time between two attempts to connect. The limits lie half a step before
// the step in which the model sees them, so that no limit ends together with an attempt.
//
// Left out: a client without a second attempt, which may fail before the waiter listens to it, and
// requests to a client that is still starting. `remote_testconductor_startup_contract.qnt` has the
// controller for any number of participants.
module remote_testconductor_client_startup_contract {
  // fraktor-added: the participants of the test, `a`, `b`, and `c`.
  pure val PARTICIPANTS = 3

  // One attempt fails before `connect-timeout`, and more than fit into it do not.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:351-353
  pure val RECONNECTS = Set(1, 5)

  // One and a half steps.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:194
  pure val CONNECT_LIMIT = 2

  // Two and a half steps, for the client and for the question of `startClient`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:208
  pure val BARRIER_LIMIT = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:146-150
  type Phase = NotStarted | Connecting | AwaitDone | Connected | Failed

  // What `startClient` has returned.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:94-101
  type Startup = NotAsked | Pending | Done | Refused

  // What the controller does with a hello.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:483-498
  type Admission = Rejected | Held | Released

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:152
  type State = {
    phase: Phase,
    startup: Startup,
    // Whether the last step has asked the client for an address and got it.
    answered: bool,
    // The attempts to connect that are left.
    reconnects: int,
    // The steps since the client has entered its phase, and since `startClient`.
    waited: int,
    sinceStart: int,
    controllerRuns: bool,
    // The names that the controller knows, and whether it still waits for participants.
    names: Set[str],
    gathers: bool,
    // Whether `c` has used its one client.
    joined: bool,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:192
  pure def notStarted(reconnects: int): State = {
    phase: NotStarted,
    startup: NotAsked,
    answered: false,
    reconnects: reconnects,
    waited: 0,
    sinceStart: 0,
    controllerRuns: false,
    names: Set(),
    gathers: true,
    joined: false,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:483-498
  pure def admission(s: State, name: str): Admission =
    if (name.in(s.names)) Rejected
    else if (s.gathers and s.names.size() + 1 < PARTICIPANTS) Held
    else Released

  // The client goes to `reached`, and the waiter tells the test unless it has given up before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:52-57
  pure def answerOf(startup: Startup, reached: Phase): Startup =
    if (startup != Pending) startup
    else match reached {
      | Connected => Done
      | Failed => Refused
      | _ => Pending
    }

  // The controller answers the hello of `b`.
  // Also Conductor.scala:374-379 and 483-498.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:197-216
  pure def introducedIn(s: State, sinceStart: int): State = {
    val verdict = admission(s, "b")
    val reached = match verdict {
      | Rejected => Failed
      | Held => AwaitDone
      | Released => Connected
    }
    {
      ...s,
      phase: reached,
      startup: answerOf(Pending, reached),
      answered: false,
      waited: 0,
      sinceStart: sinceStart,
      names: s.names.union(Set("b")),
      gathers: s.gathers and verdict == Held,
    }
  }

  // The first attempt comes at once.
  // Also lines 335 and 348-355 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:94-101
  pure def startedIn(s: State): State =
    if (s.controllerRuns) introducedIn(s, 0)
    else { ...s, phase: Connecting, startup: Pending, answered: false, reconnects: s.reconnects - 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:200-205
  pure def connectingFailedIn(s: State): State = 
    { ...s, phase: Failed, startup: answerOf(s.startup, Failed), answered: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:357-375
  pure def triedAgainIn(s: State): State =
    { ...s, answered: false, reconnects: s.reconnects - 1, waited: s.waited + 1, sinceStart: s.sinceStart + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:203-205
  pure def connectTimesOut(s: State): bool = s.phase == Connecting and s.waited + 1 >= CONNECT_LIMIT

  // The last attempt finds no controller.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:348-355
  pure def connectionFails(s: State): bool =
    s.phase == Connecting and not(connectTimesOut(s)) and not(s.controllerRuns) and s.reconnects == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:217-219
  pure def awaitTimesOut(s: State): bool = s.phase == AwaitDone and s.waited + 1 >= BARRIER_LIMIT

  // The question of `startClient` has a limit of its own, which ends with the wait or before it.
  // Also line 100 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:208-220
  pure def awaitedIn(s: State): State = {
    ...s,
    phase: if (awaitTimesOut(s)) Failed else AwaitDone,
    startup: if (s.startup == Pending and s.sinceStart + 1 >= BARRIER_LIMIT) Refused else s.startup,
    answered: false,
    waited: s.waited + 1,
    sinceStart: s.sinceStart + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:194-220
  pure def laterIn(s: State): State =
    if (s.phase == AwaitDone) awaitedIn(s)
    else if (connectTimesOut(s) or connectionFails(s)) connectingFailedIn(s)
    else if (s.controllerRuns) introducedIn(s, s.sinceStart + 1)
    else triedAgainIn(s)

  // Only a client that waits for the others hears of `c`.
  // Also Conductor.scala:483-498.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:209-216
  pure def joinedIn(s: State, name: str): State = {
    val verdict = admission(s, name)
    val reached =
      if (s.phase != AwaitDone or not(s.gathers)) s.phase
      else match verdict {
        | Rejected => Failed
        | Held => AwaitDone
        | Released => Connected
      }
    {
      ...s,
      phase: reached,
      startup: answerOf(s.startup, reached),
      answered: false,
      names: s.names.union(Set(name)),
      gathers: s.gathers and verdict == Held,
      joined: true,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:192
  action init: bool = {
    nondet reconnects = RECONNECTS.oneOf()
    state' = notStarted(reconnects)
  }

  // The client of `a` registers at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:89-101
  action startController: bool = all {
    not(state.controllerRuns),
    state' = { ...state, answered: false, controllerRuns: true, names: Set("a") },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:94-101
  action startClient: bool = all {
    state.phase == NotStarted,
    state' = startedIn(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:194-220
  action later: bool = all {
    state.phase == Connecting or state.phase == AwaitDone,
    state' = laterIn(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:483-498
  action join: bool = all {
    state.controllerRuns,
    not(state.joined),
    nondet name = Set("b", "c").oneOf()
    state' = joinedIn(state, name),
  }

  // The test asks for the address of `b` itself. A client that has failed never answers.
  // Also lines 226-236 and 300-307 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:138-141
  action ask: bool = all {
    state.phase == Connected or state.phase == Failed,
    state' = { ...state, answered: state.phase == Connected },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startController, startClient, later, join, ask }

  // The last participant comes only after the client has given up.
  // fraktor-added: next-state relation of the model for a client that waits too long.
  action lateParticipantStep: bool = any {
    startController,
    all { state.controllerRuns, startClient },
    all { state.phase == AwaitDone, later },
    all { state.phase == Failed, join },
    ask,
  }

  // fraktor-added: negative control, a client that ignores that its last attempt has failed.
  action mutantIgnoresConnectionFailure: bool = all {
    connectionFails(state),
    state' = { ...state, waited: state.waited + 1, sinceStart: state.sinceStart + 1 },
  }

  // fraktor-added: next-state relation with `mutantIgnoresConnectionFailure`.
  action mutantIgnoresConnectionFailureStep: bool = any {
    startClient,
    mutantIgnoresConnectionFailure,
    all { not(connectionFails(state)), later },
  }

  // fraktor-added: negative control, a client that looks for the controller without a limit.
  action mutantIgnoresConnectTimeout: bool = all {
    connectTimesOut(state),
    state' = triedAgainIn(state),
  }

  // fraktor-added: next-state relation with `mutantIgnoresConnectTimeout`.
  action mutantIgnoresConnectTimeoutStep: bool = any {
    startClient,
    mutantIgnoresConnectTimeout,
    all { not(connectTimesOut(state)), later },
  }

  // The question of the test still ends, but the client goes on and starts with the last participant.
  // fraktor-added: negative control, a client that waits for the others without a limit.
  action mutantIgnoresAwaitTimeout: bool = all {
    awaitTimesOut(state),
    state' = { ...state, startup: Refused, answered: false, waited: state.waited + 1, sinceStart: state.sinceStart + 1 },
  }

  // fraktor-added: next-state relation with `mutantIgnoresAwaitTimeout`.
  action mutantIgnoresAwaitTimeoutStep: bool = any {
    startController,
    startClient,
    mutantIgnoresAwaitTimeout,
    all { not(awaitTimesOut(state)), later },
    all { state.waited >= BARRIER_LIMIT, join },
    ask,
  }

  // fraktor-added: negative control, a client that goes on waiting when its name is taken.
  action mutantIgnoresRejection: bool = all {
    state.phase == AwaitDone,
    state.gathers,
    not(state.joined),
    nondet name = Set("b").oneOf()
    state' = { ...state, answered: false, gathers: false, joined: true },
  }

  // fraktor-added: next-state relation with `mutantIgnoresRejection`.
  action mutantIgnoresRejectionStep: bool = any { startController, startClient, later, mutantIgnoresRejection, ask }

  // fraktor-added: negative control, a client that starts once it is connected.
  action mutantStartsAlone: bool = all {
    state.phase == NotStarted,
    state.controllerRuns,
    admission(state, "b") == Held,
    state' = { ...state, phase: Connected, startup: Done, answered: false, names: state.names.union(Set("b")) },
  }

  // fraktor-added: next-state relation with `mutantStartsAlone`.
  action mutantStartsAloneStep: bool = any { startController, mutantStartsAlone, ask }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:52-57
  val testHearsOfTheEnd: bool = and {
    state.startup == NotAsked iff state.phase == NotStarted,
    state.startup == Pending implies state.phase == Connecting or state.phase == AwaitDone,
    state.startup == Done implies state.phase == Connected,
    state.phase == Failed implies state.startup == Refused,
  }

  // Also lines 217-219 of the same file.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:200-205
  val waitsEnd: bool = and {
    state.phase == Connecting implies state.waited < CONNECT_LIMIT and state.reconnects >= 0,
    state.phase == Connecting implies (state.reconnects + state.waited + 1).in(RECONNECTS),
    state.phase == AwaitDone implies state.waited < BARRIER_LIMIT,
    state.startup == Pending implies state.sinceStart < BARRIER_LIMIT,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:492-498
  val nobodyStartsEarly: bool = and {
    state.phase == Connected implies "b".in(state.names) and not(state.gathers),
    state.phase == AwaitDone implies "b".in(state.names) and state.gathers,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:300-307
  val onlyParticipantsAnswer: bool = state.answered implies state.phase == Connected

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    testHearsOfTheEnd,
    waitsEnd,
    nobodyStartsEarly,
    onlyParticipantsAnswer,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:348-355
  run connectionFailureTest = (state' = notStarted(1))
    .then(startClient)
    .expect(state.phase == Connecting and state.startup == Pending and invariant)
    .then(later)
    .expect(state.phase == Failed and state.startup == Refused and invariant)
    .then(startController)
    .then(ask)
    .expect(not(state.answered) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:203-205
  run connectTimeoutTest = (state' = notStarted(5))
    .then(startClient)
    .then(later)
    .expect(state.phase == Connecting and state.startup == Pending and invariant)
    .then(later)
    .expect(state.phase == Failed and state.startup == Refused and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:357-375
  run secondAttemptConnectsTest = (state' = notStarted(1))
    .then(startClient)
    .then(startController)
    .then(later)
    .expect(state.phase == AwaitDone and state.startup == Pending and invariant)
    .then(state' = joinedIn(state, "c"))
    .expect(state.phase == Connected and state.startup == Done and invariant)
    .then(ask)
    .expect(state.answered and invariant)

  // The last participant comes too late.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Player.scala:217-219
  run awaitTimeoutTest = (state' = notStarted(1))
    .then(startController)
    .then(startClient)
    .then(2.reps(_ => later))
    .expect(state.phase == AwaitDone and state.startup == Pending and invariant)
    .then(later)
    .expect(state.phase == Failed and state.startup == Refused and invariant)
    .then(state' = joinedIn(state, "c"))
    .then(ask)
    .expect(not(state.answered) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:485-491
  run takenNameTest = (state' = notStarted(1))
    .then(startController)
    .then(startClient)
    .then(state' = joinedIn(state, "b"))
    .expect(state.phase == Failed and state.startup == Refused and invariant)
}
