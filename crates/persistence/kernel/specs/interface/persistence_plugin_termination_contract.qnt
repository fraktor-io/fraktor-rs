// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A plugin starts calls in mailbox order. Completion may overtake an older call.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:409-424, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-55, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-138
// spec: persistence/src/test/scala/org/apache/pekko/persistence/LoadPluginSpec.scala:61-72
// Differences: none.
module persistence_plugin_termination_contract {
  // fraktor-added: two requests to the same plugin suffice to distinguish both orders.
  pure val CALL_IDS = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:338-381
  type SystemPhase = Running | StoppingUser | DrainingPlugins | Terminated

  // fraktor-added: observations at the mailbox, store entry and return.
  type CallStatus = Idle | Queued | Started | TimedOut | Cleaning | Completed

  // fraktor-added: track the submitted prefix independently of the observed store entries.
  type State = { phase: SystemPhase, calls: int -> CallStatus, submittedOrder: List[int], startedOrder: List[int] }

  // fraktor-added: replay labels.
  type Action = Init | SubmitCall({ id: int }) | StartCall({ id: int }) | CompleteCall({ id: int })
    | ResponseTimeout | FailSave | FinishCleanup
    | RequestSystemTerminate | BeginPluginDrain | FinishSystemTerminate | RejectLateCall({ id: int }) | Rest

  // fraktor-added: the system and one plugin.
  var state: State

  // fraktor-added: transition label.
  var lastAction: Action

  // fraktor-added: no queued or accepted work.
  pure val initial: State = { phase: Running, calls: Map(1 -> Idle, 2 -> Idle), submittedOrder: [], startedOrder: [] }

  // fraktor-added: all preceding messages have reached the store.
  pure def caughtUp(s: State): bool = s.startedOrder.length() == s.submittedOrder.length()

  // fraktor-added: outstanding work includes queued messages.
  pure def drained(s: State): bool = CALL_IDS.forall(i => s.calls.get(i) == Idle or s.calls.get(i) == Completed)

  // fraktor-added: start with an empty mailbox.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:409-424
  action submitCall(i: int): bool = all {
    state.phase == Running, state.calls.get(i) == Idle, i == state.submittedOrder.length() + 1,
    state' = { ...state, calls: state.calls.set(i, Queued), submittedOrder: state.submittedOrder.append(i) },
    lastAction' = SubmitCall({ id: i }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:238-326
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:62-128
  action startCall(i: int): bool = all {
    state.calls.get(i) == Queued,
    if (caughtUp(state)) false else state.submittedOrder[state.startedOrder.length()] == i,
    state' = { ...state, calls: state.calls.set(i, Started), startedOrder: state.startedOrder.append(i) },
    lastAction' = StartCall({ id: i }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:257-326
  action completeCall(i: int): bool = all {
    state.calls.get(i).in(Set(Started, TimedOut)), caughtUp(state), state.phase != StoppingUser,
    state' = { ...state, calls: state.calls.set(i, Completed) }, lastAction' = CompleteCall({ id: i }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:82-99
  // fraktor-added: one timed reply suffices to distinguish it from the storage return.
  action responseTimeout = all {
    state.phase == Running, state.calls.get(1) == Started, state.calls.get(2) == Idle,
    state' = { ...state, calls: state.calls.set(1, TimedOut) }, lastAction' = ResponseTimeout,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:66-84
  // fraktor-added: the delete continues the accepted save after admission has closed.
  action failSave = all {
    state.phase == DrainingPlugins, state.calls.get(1) == Started, state.calls.get(2) == Idle,
    state' = { ...state, calls: state.calls.set(1, Cleaning) }, lastAction' = FailSave,
  }

  // fraktor-added: only the return of the cleanup delete releases the failed save.
  action finishCleanup = all {
    state.calls.get(1) == Cleaning,
    state' = { ...state, calls: state.calls.set(1, Completed) }, lastAction' = FinishCleanup,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:338-352
  action requestSystemTerminate = all {
    state.phase == Running, state' = { ...state, phase: StoppingUser }, lastAction' = RequestSystemTerminate,
  }

  // fraktor-added: place the drain behind all requests sent before user shutdown.
  action beginPluginDrain = all {
    state.phase == StoppingUser, caughtUp(state),
    state' = { ...state, phase: DrainingPlugins }, lastAction' = BeginPluginDrain,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:364-381
  action finishSystemTerminate = all {
    state.phase == DrainingPlugins, drained(state),
    state' = { ...state, phase: Terminated }, lastAction' = FinishSystemTerminate,
  }

  // fraktor-added: a late request cannot enter the store while the last call is outstanding.
  action rejectLateCall(i: int): bool = all {
    state.phase == DrainingPlugins, not(drained(state)), state.calls.get(i) == Idle,
    state' = state, lastAction' = RejectLateCall({ id: i }),
  }

  // fraktor-added: termination is absorbing.
  action step: bool = any {
    nondet i = CALL_IDS.oneOf()
    any { submitCall(i), startCall(i), completeCall(i), rejectLateCall(i) },
    responseTimeout, failSave, finishCleanup, requestSystemTerminate, beginPluginDrain, finishSystemTerminate,
    all { state.phase == Terminated, state' = state, lastAction' = Rest },
  }

  // fraktor-added: the store observes a prefix of the mailbox sequence.
  val startOrderMatchesSubmission = state.startedOrder.indices().forall(i => state.startedOrder[i] == state.submittedOrder[i])

  // fraktor-added: the system cannot stop with an outstanding call.
  val terminationLosesNoAcceptedCall = state.phase != Terminated or drained(state)

  // fraktor-added: the drain seals the prefix.
  val noLateStartAfterDrain = (state.phase == DrainingPlugins or state.phase == Terminated) implies caughtUp(state)

  // fraktor-added: check the three properties together.
  val invariant: bool = startOrderMatchesSubmission and terminationLosesNoAcceptedCall and noLateStartAfterDrain

  // fraktor-added: shut down with two queued calls and complete the second one first.
  run drainTest = init.then(submitCall(1)).then(submitCall(2)).then(requestSystemTerminate)
    .then(startCall(1)).then(startCall(2)).then(beginPluginDrain).then(completeCall(2))
    .expect(invariant and not(drained(state))).then(completeCall(1)).then(finishSystemTerminate)
    .expect(invariant and state.phase == Terminated)

  // fraktor-added: a completed call before shutdown and a second call still open.
  run oneOpenTest = init.then(submitCall(1)).then(startCall(1)).then(completeCall(1))
    .then(submitCall(2)).then(startCall(2)).then(requestSystemTerminate).then(beginPluginDrain)
    .then(completeCall(2)).then(finishSystemTerminate).expect(invariant)

  // fraktor-added: the first call keeps the system alive while a second request arrives too late.
  run closedAdmissionTest = init.then(submitCall(1)).then(startCall(1)).then(requestSystemTerminate)
    .then(beginPluginDrain).then(rejectLateCall(2)).then(completeCall(1)).then(finishSystemTerminate)
    .expect(invariant and state.calls.get(2) == Idle)

  // fraktor-added: the response expires while the storage operation is still live.
  run timeoutDrainTest = init.then(submitCall(1)).then(startCall(1)).then(responseTimeout)
    .then(requestSystemTerminate).then(beginPluginDrain).expect(invariant and not(drained(state)))
    .then(completeCall(1)).then(finishSystemTerminate).expect(invariant)

  // fraktor-added: keep the system alive for the cleanup of a failed save.
  run failedSaveDrainTest = init.then(submitCall(1)).then(startCall(1)).then(requestSystemTerminate)
    .then(beginPluginDrain).then(failSave).expect(invariant and not(drained(state)))
    .then(finishCleanup).then(finishSystemTerminate).expect(invariant)

  // fraktor-added: a timed reply incorrectly releases the hook before the store returns.
  run releasedOnTimeoutTest = init.then(submitCall(1)).then(startCall(1)).then(responseTimeout)
    .then(requestSystemTerminate)
    .then(all { state' = { ...state, phase: Terminated }, lastAction' = BeginPluginDrain })
    .expect(not(terminationLosesNoAcceptedCall))

  // fraktor-added: the failed save incorrectly ends without its cleanup.
  run skippedCleanupTest = init.then(submitCall(1)).then(startCall(1)).then(requestSystemTerminate)
    .then(beginPluginDrain)
    .then(all { state' = { ...state, calls: state.calls.set(1, Completed) }, lastAction' = FailSave })
    .expect(drained(state))

  // fraktor-added: negative control for a hook that acknowledges the outstanding call.
  run earlyShutdownTest = init.then(submitCall(1)).then(startCall(1)).then(requestSystemTerminate)
    .then(all { state' = { ...state, phase: Terminated }, lastAction' = BeginPluginDrain })
    .expect(not(terminationLosesNoAcceptedCall))

  // fraktor-added: negative control for dispatching the second request before the first.
  run reversedStartTest = init.then(submitCall(1)).then(submitCall(2))
    .then(all {
      state' = { ...state, calls: state.calls.set(2, Started), startedOrder: [2] },
      lastAction' = StartCall({ id: 2 }),
    }).expect(not(startOrderMatchesSubmission))
}
