// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The barriers of a multi-node test, as the clients behind the controller see them: who passes,
// who is told of a failure, and until when a barrier waits.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:454-692
// spec: remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:269-556
// Differences: none.
//
// The controller supervises the coordinator, so a failure and what follows from it are one step.
// Time stands still between two steps, except in `timeOut`, where the barrier waits to its end.
//
// `remote_testconductor_startup_contract.qnt` has the startup of the participants.
//
// Left out: two roles with one connection, and an entry of a client that has arrived already.
module remote_testconductor_barrier_contract {
  // fraktor-added: the roles of one run of the model. Each has a connection of its own.
  pure val NODES = Set("a", "b", "c")

  // fraktor-added: the open barrier and a wrong one.
  pure val BARRIERS = Set("b1", "b2")

  // fraktor-added: the seconds that a client is ready to wait.
  pure val DEADLINES = Set(2, 5, 10)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:549-551
  type Phase = Idle | Waiting

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:561-583
  type Fault = NoFault | BarrierTimeout | FailedBarrier | DuplicateNode | WrongBarrier | BarrierEmpty | ClientLost

  // `passed` and `refused` have the clients that the last step has told the result of a barrier.
  // Also Conductor.scala:555.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:605
  type State = {
    phase: Phase,
    registered: Set[str],
    arrived: Set[str],
    barrier: str,
    // The seconds after which the open barrier fails, or 0 without one.
    deadline: int,
    // The longest time that the open barrier may still wait.
    opened: int,
    failed: bool,
    fault: Fault,
    passed: Set[str],
    refused: Set[str],
    // The seconds that the last step has waited for the end of a barrier.
    waited: int,
    // The client that is gone since the last step.
    lost: Set[str],
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:612
  pure val initial: State = {
    phase: Idle, registered: Set(), arrived: Set(), barrier: "", deadline: 0, opened: 0, failed: false,
    fault: NoFault, passed: Set(), refused: Set(), waited: 0, lost: Set(),
  }

  // fraktor-added: a step tells only its own results.
  pure def quiet(s: State): State =
    { ...s, fault: NoFault, passed: Set(), refused: Set(), waited: 0, lost: Set() }

  // The coordinator starts again without clients, and all later barriers fail.
  // Also Conductor.scala:468-471.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:605-612
  pure def restarted(s: State, fault: Fault, told: Set[str]): State =
    { ...initial, failed: true, fault: fault, refused: told }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:676-686
  pure def handleBarrier(s: State): State =
    if (s.arrived == Set()) { ...s, phase: Idle, barrier: "", deadline: 0, opened: 0 }
    else if (s.registered.exclude(s.arrived) == Set())
      { ...s, phase: Idle, barrier: "", deadline: 0, opened: 0, arrived: Set(), passed: s.arrived }
    else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:615-617
  pure def registeredIn(s: State, node: str): State =
    if (node.in(s.registered)) restarted(s, DuplicateNode, s.arrived)
    else { ...s, registered: s.registered.union(Set(node)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:618-625
  pure def disconnectedIn(s: State, node: str): State =
    if (s.arrived == Set()) { ...s, registered: s.registered.exclude(Set(node)) }
    else if (not(node.in(s.registered))) s
    else { ...restarted(s, ClientLost, s.arrived.exclude(Set(node))), lost: Set(node) }

  // The controller tells the client that names the wrong barrier, and those that wait.
  // Also Conductor.scala:458 and 651-652.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:667-668
  pure def wrong(s: State, node: str): State =
    restarted(s, WrongBarrier, s.arrived.union(Set(node)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:630-639
  pure def opened(s: State, node: str, name: str, time: int): State =
    if (s.failed) { ...s, refused: Set(node) }
    else if (s.registered == Set(node)) { ...s, passed: Set(node) }
    else if (not(node.in(s.registered))) { ...s, refused: Set(node) }
    else { ...s, phase: Waiting, arrived: Set(node), barrier: name, deadline: time, opened: time }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:651-660
  pure def joined(s: State, node: str, name: str, time: int): State =
    if (name != s.barrier) wrong(s, node)
    else handleBarrier({
      ...s,
      arrived: s.arrived.union(Set(node).intersect(s.registered)),
      deadline: if (time < s.deadline) time else s.deadline,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:628-660
  pure def enteredIn(s: State, node: str, name: str, time: int): State =
    match s.phase {
      | Idle => opened(s, node, name, time)
      | Waiting => joined(s, node, name, time)
    }

  // The controller lets the coordinator go on when there is nobody to remove.
  // Also Conductor.scala:457 and 640-642.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:661-666
  pure def removedFrom(s: State, node: str): State =
    match s.phase {
      | Idle =>
        if (s.registered == Set()) { ...s, fault: BarrierEmpty }
        else { ...s, registered: s.registered.exclude(Set(node)) }
      | Waiting =>
        if (not(node.in(s.registered))) s
        else handleBarrier({
          ...s,
          registered: s.registered.exclude(Set(node)),
          arrived: s.arrived.exclude(Set(node)),
        })
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:667-669
  pure def failedIn(s: State, node: str, name: str): State =
    if (name != s.barrier) wrong(s, node) else restarted(s, FailedBarrier, s.arrived)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:612
  action init: bool = state' = initial

  // fraktor-added: start of the replayed walks, with some clients that have registered.
  action initRegistered: bool = {
    nondet clients = Set(Set(), Set("a"), Set("a", "b"), NODES).oneOf()
    state' = { ...initial, registered: clients }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:615-617
  action register: bool = {
    nondet node = NODES.oneOf()
    state' = registeredIn(quiet(state), node)
  }

  // Also Conductor.scala:630-639.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:651-660
  action enter: bool = {
    nondet node = NODES.oneOf()
    nondet name = BARRIERS.oneOf()
    nondet time = DEADLINES.oneOf()
    all {
      not(node.in(state.arrived)),
      state' = enteredIn(quiet(state), node, name, time),
    }
  }

  // Also Conductor.scala:527-528 and 640-642.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:661-666
  action remove: bool = {
    nondet node = NODES.oneOf()
    state' = removedFrom(quiet(state), node)
  }

  // Also Conductor.scala:503-505.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:618-625
  action disconnect: bool = {
    nondet node = NODES.oneOf()
    state' = disconnectedIn(quiet(state), node)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:667-669
  action giveUp: bool = {
    nondet node = NODES.oneOf()
    nondet name = BARRIERS.oneOf()
    all {
      state.phase == Waiting,
      state' = failedIn(quiet(state), node, name),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:670-671
  action timeOut: bool = all {
    state.phase == Waiting,
    state' = { ...restarted(quiet(state), BarrierTimeout, state.arrived), waited: state.deadline },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { register, enter, remove, disconnect, giveUp, timeOut }

  // fraktor-added: negative control, a coordinator that starts again when there is nobody to remove.
  action mutantResumeSetsFailed: bool = {
    nondet node = NODES.oneOf()
    val after = removedFrom(quiet(state), node)
    state' = { ...after, failed: after.failed or after.fault == BarrierEmpty }
  }

  // Each negative control walks through the steps that its difference needs, and no others.
  // fraktor-added: next-state relation with `mutantResumeSetsFailed`.
  action mutantResumeSetsFailedStep: bool = any { register, enter, mutantResumeSetsFailed }

  // fraktor-added: negative control, a later deadline that takes the place of the first one.
  action mutantLengthenDeadline: bool = {
    nondet node = NODES.oneOf()
    nondet name = BARRIERS.oneOf()
    nondet time = DEADLINES.oneOf()
    val after = enteredIn(quiet(state), node, name, time)
    all {
      not(node.in(state.arrived)),
      state' = if (state.phase == Waiting and after.phase == Waiting) { ...after, deadline: time } else after,
    }
  }

  // fraktor-added: next-state relation with `mutantLengthenDeadline`.
  action mutantLengthenDeadlineStep: bool = any { mutantLengthenDeadline, timeOut }

  // fraktor-added: negative control, a lost client that is told of the failure it has caused.
  action mutantLostClientIsTold: bool = {
    nondet node = NODES.oneOf()
    val after = disconnectedIn(quiet(state), node)
    state' = if (after.fault == ClientLost) { ...after, refused: state.arrived } else after
  }

  // fraktor-added: next-state relation with `mutantLostClientIsTold`.
  action mutantLostClientIsToldStep: bool = any { enter, mutantLostClientIsTold }

  // fraktor-added: negative control, a removed client that passes the barrier at which it was alone.
  action mutantLastArrivedPasses: bool = {
    nondet node = NODES.oneOf()
    val after = removedFrom(quiet(state), node)
    state' = if (state.phase == Waiting and after.phase == Idle and after.passed == Set())
      { ...after, passed: Set(node) } else after
  }

  // fraktor-added: next-state relation with `mutantLastArrivedPasses`.
  action mutantLastArrivedPassesStep: bool = any { enter, mutantLastArrivedPasses }

  // fraktor-added: negative control, an unknown client whose end fails the open barrier.
  action mutantUnknownDisconnectFails: bool = {
    nondet node = NODES.oneOf()
    state' = if (state.arrived != Set() and not(node.in(state.registered)))
      restarted(state, ClientLost, state.arrived) else disconnectedIn(quiet(state), node)
  }

  // fraktor-added: next-state relation with `mutantUnknownDisconnectFails`.
  action mutantUnknownDisconnectFailsStep: bool = any { enter, mutantUnknownDisconnectFails }

  // fraktor-added: negative control, a client that names a wrong barrier and is not told.
  action mutantWrongBarrierSkipsOffender: bool = {
    nondet node = NODES.oneOf()
    nondet name = BARRIERS.oneOf()
    nondet time = DEADLINES.oneOf()
    val after = enteredIn(quiet(state), node, name, time)
    all {
      not(node.in(state.arrived)),
      state' = if (after.fault == WrongBarrier) { ...after, refused: state.arrived } else after,
    }
  }

  // fraktor-added: next-state relation with `mutantWrongBarrierSkipsOffender`.
  action mutantWrongBarrierSkipsOffenderStep: bool = any { register, mutantWrongBarrierSkipsOffender }

  // fraktor-added: negative control, a restarted coordinator that goes on as before.
  action mutantIgnoreFailedLatch: bool = {
    nondet node = NODES.oneOf()
    nondet name = BARRIERS.oneOf()
    nondet time = DEADLINES.oneOf()
    val after = enteredIn({ ...quiet(state), failed: false }, node, name, time)
    all {
      not(node.in(state.arrived)),
      state' = { ...after, failed: state.failed or after.failed },
    }
  }

  // fraktor-added: next-state relation with `mutantIgnoreFailedLatch`.
  action mutantIgnoreFailedLatchStep: bool = any { register, mutantIgnoreFailedLatch }

  // Also Conductor.scala:637-639.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:676-686
  val waitingHasArrivals: bool = state.phase == Waiting iff state.arrived != Set()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:653
  val arrivedAreRegistered: bool = state.arrived.subseteq(state.registered)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:631-632
  val restartedFailsAll: bool = state.failed implies state.passed == Set() and state.phase == Idle

  // Only the failure of an empty coordinator leaves the coordinator as it is.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:454-466
  val onlyRestartsSetTheLatch: bool = match state.fault {
    | NoFault => true
    | BarrierEmpty => state.refused == Set() and state.registered == Set()
    | BarrierTimeout => state.failed and state.waited > 0
    | FailedBarrier => state.failed
    | DuplicateNode => state.failed
    | WrongBarrier => state.failed
    | ClientLost => state.failed
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:654-660
  val deadlineOnlyShortens: bool = state.deadline <= state.opened

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f multi-node-testkit/src/main/scala/org/apache/pekko/remote/testconductor/Conductor.scala:624
  val lostIsNotTold: bool = state.lost.intersect(state.refused) == Set()

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    waitingHasArrivals,
    arrivedAreRegistered,
    restartedFailsAll,
    onlyRestartsSetTheLatch,
    deadlineOnlyShortens,
    lostIsNotTold,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:86-101
  run joiningNodeTest = init
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "b"))
    .then(state' = enteredIn(quiet(state), "a", "b1", 5))
    .then(state' = registeredIn(quiet(state), "c"))
    .then(state' = enteredIn(quiet(state), "b", "b1", 5))
    .expect(state.phase == Waiting and state.passed == Set() and invariant)
    .then(state' = enteredIn(quiet(state), "c", "b1", 5))
    .expect(state.passed == NODES and state.phase == Idle and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:103-120
  run leavingNodeTest = init
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "b"))
    .then(state' = registeredIn(quiet(state), "c"))
    .then(state' = enteredIn(quiet(state), "a", "b1", 5))
    .then(state' = enteredIn(quiet(state), "b", "b1", 5))
    .then(state' = removedFrom(quiet(state), "a"))
    .then(state' = disconnectedIn(quiet(state), "a"))
    .expect(state.phase == Waiting and state.arrived == Set("b") and invariant)
    .then(state' = removedFrom(quiet(state), "c"))
    .expect(state.passed == Set("b") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:122-131
  run lastArrivedRemovedTest = init
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "b"))
    .then(state' = enteredIn(quiet(state), "a", "b1", 5))
    .then(state' = removedFrom(quiet(state), "a"))
    .expect(state.phase == Idle and state.passed == Set() and invariant)
    .then(state' = enteredIn(quiet(state), "b", "b2", 5))
    .expect(state.passed == Set("b") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:377-413
  run disconnectedNodeTest = init
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "b"))
    .then(state' = enteredIn(quiet(state), "a", "b1", 5))
    .then(state' = disconnectedIn(quiet(state), "c"))
    .expect(state.phase == Waiting and invariant)
    .then(state' = disconnectedIn(quiet(state), "b"))
    .expect(state.fault == ClientLost and state.refused == Set("a") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:415-431
  run wrongBarrierTest = init
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "b"))
    .then(state' = enteredIn(quiet(state), "a", "b1", 5))
    .then(state' = enteredIn(quiet(state), "b", "b2", 5))
    .expect(state.fault == WrongBarrier and state.refused == Set("a", "b") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:466-502
  run restartedCoordinatorFailsTest = init
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "a"))
    .expect(state.fault == DuplicateNode and invariant)
    .then(state' = enteredIn(quiet(state), "a", "b1", 5))
    .expect(state.refused == Set("a") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:504-550
  run shortestTimeoutTest = init
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = registeredIn(quiet(state), "b"))
    .then(state' = registeredIn(quiet(state), "c"))
    .then(state' = enteredIn(quiet(state), "a", "b1", 10))
    .then(state' = enteredIn(quiet(state), "b", "b1", 2))
    .expect(state.deadline == 2 and invariant)
    .then(timeOut)
    .expect(state.waited == 2 and state.refused == Set("a", "b") and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote-tests/src/test/scala/org/apache/pekko/remote/testconductor/BarrierSpec.scala:271-282
  run nobodyToRemoveTest = init
    .then(state' = removedFrom(quiet(state), "a"))
    .expect(state.fault == BarrierEmpty and not(state.failed) and invariant)
    .then(state' = registeredIn(quiet(state), "a"))
    .then(state' = enteredIn(quiet(state), "a", "b1", 5))
    .expect(state.passed == Set("a") and invariant)
}
