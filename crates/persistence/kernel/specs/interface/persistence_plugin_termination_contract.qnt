// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A plugin starts calls in mailbox order, and shutdown waits for every queued call in any order. Completion may overtake an older call.
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:409-424, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-55, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:135-138
// spec: persistence/src/test/scala/org/apache/pekko/persistence/LoadPluginSpec.scala:61-72
// Differences: none.
module persistence_plugin_termination_contract {
  // fraktor-added: two requests to the same plugin suffice to distinguish both orders.
  pure val CALL_IDS = Set(1, 2)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:338-381
  type SystemPhase = Running | MailboxFull | WaitingForSpace | PriorityMailbox | MarkerAhead | StartingPlugin | WaitingForFactory | StoppingUser | DrainingPlugins | StoreRestarted | Discarding | Terminated

  // fraktor-added: observations at the mailbox, store entry and return.
  type CallStatus = Idle | Queued | Started | TimedOut | Cleaning | Completed | Rejected | FailureQueued | StoreStopped | Discarded
    | ReadingHighest | FirstBatch | AwaitingAck | SecondBatch | ReplayFailed | ReplayCancelled | DeliveryRefused

  // fraktor-added: track the submitted prefix independently of the observed store entries.
  type State = { phase: SystemPhase, calls: int -> CallStatus, submittedOrder: List[int], startedOrder: List[int] }

  // fraktor-added: replay labels.
  type Action = Init | SubmitCall({ id: int }) | StartCall({ id: int }) | CompleteCall({ id: int })
    | FillPriorityMailbox | StopWithPriorityMailbox | DispatchPastMarker
    | FillMailbox | StopWithFullMailbox | DispatchQueued | RejectFullStart({ panics: bool })
    | QueueDuringStartup | StopDuringStartup | FactoryReady | FactoryFailed({ panics: bool })
    | RetryCleanup | QueueFailureBeforeStop | StopBeforeFailure | RetainDeadLetter | EndWithRetainedLetter
    | RequestReplay | ReadHighest | FinishFirstBatch | AcknowledgeBatch | FinishReplay | FailReplay | CancelReplay | LookupTimeout | RefuseDelivery({ byRelay: bool })
    | RestartStore | FailAfterRestart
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

  // fraktor-added: the calls 1 to `last`, which are numbered in the order of their submission.
  pure def callsUpTo(last: int): List[int] = if (last == 1) [1] else [1, 2]

  // fraktor-added: outstanding work includes queued messages.
  pure def drained(s: State): bool = CALL_IDS.forall(i => s.calls.get(i).in(Set(Idle, Completed, Rejected, Discarded, ReplayFailed, ReplayCancelled, DeliveryRefused)))

  // fraktor-added: a replay moves on while the plugin serves its mailbox, also after admission has closed.
  pure def replayMoves(s: State, from: CallStatus): bool = s.phase.in(Set(Running, DrainingPlugins)) and s.calls.get(1) == from

  // fraktor-added: start with an empty mailbox.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:409-424
  action submitCall(i: int): bool = all {
    state.phase == Running, state.calls.get(i) == Idle, i == state.submittedOrder.length() + 1,
    state' = { ...state, calls: state.calls.set(i, Queued), submittedOrder: callsUpTo(i) },
    lastAction' = SubmitCall({ id: i }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:238-326
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:62-128
  action startCall(i: int): bool = all {
    state.phase.in(Set(Running, StoppingUser)), state.calls.get(i) == Queued, i == state.startedOrder.length() + 1,
    state' = { ...state, calls: state.calls.set(i, Started), startedOrder: callsUpTo(i) },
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:409-424
  // fraktor-added: pause the first construction with a request already addressed to its actor.
  action queueDuringStartup = all {
    state == initial,
    state' = { ...state, phase: StartingPlugin, calls: state.calls.set(1, Queued), submittedOrder: [1] },
    lastAction' = QueueDuringStartup,
  }

  // fraktor-added: the user guardian has stopped while the plugin factory is still running.
  action stopDuringStartup = all {
    state.phase == StartingPlugin,
    state' = { ...state, phase: WaitingForFactory }, lastAction' = StopDuringStartup,
  }

  // fraktor-added: the queued call reaches storage before the mailbox marker.
  action factoryReady = all {
    state.phase == WaitingForFactory,
    state' = { ...state, phase: DrainingPlugins, calls: state.calls.set(1, Started), startedOrder: [1] },
    lastAction' = FactoryReady,
  }

  // fraktor-added: a failed constructor stops the actor without admitting a storage call.
  action factoryFailed(panics: bool): bool = all {
    state.phase == WaitingForFactory,
    state' = { ...state, phase: Terminated, calls: state.calls.set(1, Rejected) }, lastAction' = FactoryFailed({ panics: panics }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:66-84
  // fraktor-added: hold the actor in receive while the failed save is delivered to its mailbox.
  action queueFailureBeforeStop = all {
    state.phase == Running, state.calls.get(1) == Started, state.calls.get(2) == Idle,
    state' = { ...state, phase: Discarding, calls: state.calls.set(1, FailureQueued) },
    lastAction' = QueueFailureBeforeStop,
  }

  // fraktor-added: reverse the order so that storage is still running when the actor stops.
  action stopBeforeFailure = all {
    state.phase == Running, state.calls.get(1) == Started, state.calls.get(2) == Idle,
    state' = { ...state, phase: Discarding, calls: state.calls.set(1, StoreStopped) },
    lastAction' = StopBeforeFailure,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:354-368
  // fraktor-added: the listener keeps the failed delivery after the actor and the save have both ended.
  action retainDeadLetter = all {
    state.calls.get(1).in(Set(FailureQueued, StoreStopped)),
    state' = { ...state, calls: state.calls.set(1, Discarded) }, lastAction' = RetainDeadLetter,
  }

  // fraktor-added: a full live store retries the refused failure notification and starts one delete.
  action retryCleanup = all {
    state.phase == Running, state.calls.get(1) == Started, state.calls.get(2) == Idle,
    state' = { ...state, phase: Discarding, calls: state.calls.set(1, Cleaning) }, lastAction' = RetryCleanup,
  }

  // fraktor-added: an observer can retain dead letters indefinitely without holding the hook.
  action endWithRetainedLetter = all {
    state.phase == Discarding, state.calls.get(1).in(Set(Discarded, Completed)),
    state' = { ...state, phase: Terminated }, lastAction' = EndWithRetainedLetter,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:581-595
  // fraktor-added: a third send overflows the two-place mailbox while the backend constructor waits.
  action fillMailbox = all {
    state == initial,
    state' = { ...state, phase: MailboxFull, calls: Map(1 -> Queued, 2 -> Queued), submittedOrder: [1, 2] },
    lastAction' = FillMailbox,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala:665-674
  // fraktor-added: an empty identity from a full queue leaves the barrier outstanding.
  action stopWithFullMailbox = all {
    state.phase == MailboxFull,
    state' = { ...state, phase: WaitingForSpace }, lastAction' = StopWithFullMailbox,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:588-598
  // fraktor-added: the retried barrier runs behind both accepted requests.
  action dispatchQueued = all {
    state.phase == WaitingForSpace,
    state' = { ...state, phase: DrainingPlugins, calls: Map(1 -> Started, 2 -> Started), startedOrder: [1, 2] },
    lastAction' = DispatchQueued,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:804-810
  // fraktor-added: a stable priority queue ranks the identity request ahead of both storage requests.
  action fillPriorityMailbox = all {
    state == initial,
    state' = { ...state, phase: PriorityMailbox, calls: Map(1 -> Queued, 2 -> Queued), submittedOrder: [1, 2] },
    lastAction' = FillPriorityMailbox,
  }

  // fraktor-added: the marker is sent last and is the next envelope that the plugin takes.
  action stopWithPriorityMailbox = all {
    state.phase == PriorityMailbox,
    state' = { ...state, phase: MarkerAhead }, lastAction' = StopWithPriorityMailbox,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:350-354
  // fraktor-added: a marker that finds messages in the mailbox leaves admission open and is sent again.
  // Only a marker that finds it empty seals the prefix, whatever order the mailbox has.
  action dispatchPastMarker = all {
    state.phase == MarkerAhead,
    state' = { ...state, phase: DrainingPlugins, calls: Map(1 -> Started, 2 -> Started), startedOrder: [1, 2] },
    lastAction' = DispatchPastMarker,
  }

  // fraktor-added: death watch settles the barrier if construction fails before the first dequeue.
  action rejectFullStart(panics: bool): bool = all {
    state.phase.in(Set(WaitingForSpace, MarkerAhead)),
    state' = { ...state, phase: Terminated, calls: Map(1 -> Rejected, 2 -> Rejected) },
    lastAction' = RejectFullStart({ panics: panics }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:201-225
  // fraktor-added: a requester below /system asks for three events in batches of two.
  action requestReplay = all {
    state == initial,
    state' = { ...state, calls: state.calls.set(1, ReadingHighest), submittedOrder: [1], startedOrder: [1] },
    lastAction' = RequestReplay,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:378-387
  action readHighest = all {
    replayMoves(state, ReadingHighest),
    state' = { ...state, calls: state.calls.set(1, FirstBatch) }, lastAction' = ReadHighest,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:389-402
  // fraktor-added: no storage call is open now, but the replay still is.
  action finishFirstBatch = all {
    replayMoves(state, FirstBatch),
    state' = { ...state, calls: state.calls.set(1, AwaitingAck) }, lastAction' = FinishFirstBatch,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:404-411
  action acknowledgeBatch = all {
    replayMoves(state, AwaitingAck),
    state' = { ...state, calls: state.calls.set(1, SecondBatch) }, lastAction' = AcknowledgeBatch,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:389-395
  // fraktor-added: the requester has every event and the success.
  action finishReplay = all {
    replayMoves(state, SecondBatch),
    state' = { ...state, calls: state.calls.set(1, Completed) }, lastAction' = FinishReplay,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:419-420
  action failReplay = all {
    state.phase.in(Set(Running, DrainingPlugins)), state.calls.get(1).in(Set(ReadingHighest, FirstBatch, SecondBatch)),
    state' = { ...state, calls: state.calls.set(1, ReplayFailed) }, lastAction' = FailReplay,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:422-424
  // fraktor-added: the requester ends between the two batches.
  action cancelReplay = all {
    replayMoves(state, AwaitingAck),
    state' = { ...state, calls: state.calls.set(1, ReplayCancelled) }, lastAction' = CancelReplay,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:201-225
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:389-411
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:561-575
  // fraktor-added: a full mailbox refuses what the replay needs next. The journal refuses its own progress or the acknowledgement,
  // the relay the end of a batch or of the replay. As in Pekko nobody sends the message again and the replay stops there, so it
  // gives its admission back.
  action refuseDelivery(byRelay: bool): bool = all {
    state.phase.in(Set(Running, DrainingPlugins)), state.calls.get(1).in(Set(ReadingHighest, FirstBatch, AwaitingAck, SecondBatch)),
    state' = { ...state, calls: state.calls.set(1, DeliveryRefused) }, lastAction' = RefuseDelivery({ byRelay: byRelay }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:217-224
  // fraktor-added: the requester hears of the failure while the storage still reads.
  action lookupTimeout = all {
    state.phase == Running, state.calls.get(1) == ReadingHighest,
    state' = { ...state, calls: state.calls.set(1, TimedOut) }, lastAction' = LookupTimeout,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:66-84
  // fraktor-added: a message of the plugin fails while a save is in the storage.
  action restartStore = all {
    state.phase == Running, state.calls.get(1) == Started, state.calls.get(2) == Idle,
    state' = { ...state, phase: StoreRestarted }, lastAction' = RestartStore,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:66-84
  // fraktor-added: the reference outlasts the restart, so the next incarnation gets the failure and cleans up.
  action failAfterRestart = all {
    state.phase == StoreRestarted,
    state' = { ...state, phase: Discarding, calls: state.calls.set(1, Cleaning) }, lastAction' = FailAfterRestart,
  }

  // fraktor-added: termination is absorbing.
  // Who refuses a delivery changes only the label, so one of the two is enough here. The runs name both.
  action step: bool = any {
    nondet i = CALL_IDS.oneOf()
    any { submitCall(i), startCall(i), completeCall(i) },
    nondet panics = Set(false, true).oneOf()
    any { rejectFullStart(panics), factoryFailed(panics) },
    rejectLateCall(2),
    fillPriorityMailbox, stopWithPriorityMailbox, dispatchPastMarker,
    fillMailbox, stopWithFullMailbox, dispatchQueued,
    retryCleanup, queueFailureBeforeStop, stopBeforeFailure, retainDeadLetter, endWithRetainedLetter,
    requestReplay, readHighest, finishFirstBatch, acknowledgeBatch, finishReplay, failReplay, cancelReplay, lookupTimeout, refuseDelivery(false),
    restartStore, failAfterRestart,
    queueDuringStartup, stopDuringStartup, factoryReady,
    responseTimeout, failSave, finishCleanup, requestSystemTerminate, beginPluginDrain, finishSystemTerminate,
    all { state.phase == Terminated, state' = state, lastAction' = Rest },
  }

  // fraktor-added: the store observes a prefix of the mailbox sequence.
  val startOrderMatchesSubmission = state.startedOrder == [] or state.startedOrder == state.submittedOrder or
    (state.startedOrder.length() == 1 and state.submittedOrder.length() == 2 and state.startedOrder[0] == state.submittedOrder[0])

  // fraktor-added: the system cannot stop with an outstanding call.
  val terminationLosesNoAcceptedCall = state.phase != Terminated or drained(state)

  // fraktor-added: the drain seals the prefix.
  val noLateStartAfterDrain = (state.phase == DrainingPlugins or state.phase == Terminated) implies
    (caughtUp(state) or (state.startedOrder == [] and
      CALL_IDS.forall(i => state.calls.get(i).in(Set(Idle, Rejected)))))

  // fraktor-added: a plugin that rejects a request has let none into storage.
  val rejectedBeforeEntry = CALL_IDS.exists(i => state.calls.get(i) == Rejected) implies state.startedOrder == []

  // fraktor-added: a diagnostic copy never counts as outstanding storage during shutdown.
  val retainedLetterCannotBlock = (state.calls.get(1) == Discarded) implies
    (state.phase == Discarding or state.phase == Terminated)

  // fraktor-added: check the properties together.
  val invariant: bool = startOrderMatchesSubmission and terminationLosesNoAcceptedCall and noLateStartAfterDrain and rejectedBeforeEntry and retainedLetterCannotBlock

  // fraktor-added: admission closes during the lookup, and the replay still gets both batches and its end.
  run replayAcrossTerminationTest = init.then(requestReplay).then(requestSystemTerminate).then(beginPluginDrain)
    .then(rejectLateCall(2)).then(readHighest).then(finishFirstBatch).expect(invariant and not(drained(state)))
    .then(acknowledgeBatch).then(finishReplay).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: admission closes when no storage call is open.
  run replayBetweenBatchesTest = init.then(requestReplay).then(readHighest).then(finishFirstBatch)
    .then(requestSystemTerminate).then(beginPluginDrain).then(rejectLateCall(2)).expect(invariant and not(drained(state)))
    .then(acknowledgeBatch).then(finishReplay).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: a failed lookup gives the admission back.
  run failedLookupDrainTest = init.then(requestReplay).then(requestSystemTerminate).then(beginPluginDrain)
    .then(failReplay).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: so does a failed batch.
  run failedBatchDrainTest = init.then(requestReplay).then(requestSystemTerminate).then(beginPluginDrain)
    .then(readHighest).then(failReplay).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: nobody acknowledges the batch of a requester that has ended.
  run cancelledReplayDrainTest = init.then(requestReplay).then(readHighest).then(finishFirstBatch)
    .then(requestSystemTerminate).then(beginPluginDrain).expect(invariant and not(drained(state)))
    .then(cancelReplay).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: a lookup that has timed out still holds the system until the storage returns.
  run timedOutLookupDrainTest = init.then(requestReplay).then(lookupTimeout).then(requestSystemTerminate)
    .then(beginPluginDrain).expect(invariant and not(drained(state)))
    .then(completeCall(1)).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: the end of the lookup is lost before shutdown, and the replay does not hold the system.
  run refusedLookupDrainTest = init.then(requestReplay).then(refuseDelivery(false)).then(requestSystemTerminate)
    .then(beginPluginDrain).expect(invariant and drained(state))
    .then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: the end of a batch is lost after admission has closed.
  run refusedBatchDrainTest = init.then(requestReplay).then(requestSystemTerminate).then(beginPluginDrain)
    .then(readHighest).expect(invariant and not(drained(state)))
    .then(refuseDelivery(false)).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: nobody acknowledges the first batch, because the journal refused to hear of it.
  run refusedAckDrainTest = init.then(requestReplay).then(readHighest).then(finishFirstBatch)
    .then(refuseDelivery(false)).then(requestSystemTerminate).then(beginPluginDrain).expect(invariant and drained(state))
    .then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: the relay refuses the end of a batch, which is the end of the replay when no event is left.
  run refusedRelayDrainTest = init.then(requestReplay).then(readHighest).then(refuseDelivery(true))
    .then(requestSystemTerminate).then(beginPluginDrain).expect(invariant and drained(state))
    .then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: negative control for an admission that waits for a relay which never hears of the end.
  run retainedRelayTest = init.then(requestReplay).then(readHighest).then(refuseDelivery(true))
    .then(requestSystemTerminate).then(beginPluginDrain).then(all { state' = state, lastAction' = FinishSystemTerminate })
    .expect(drained(state) and state.phase == DrainingPlugins)

  // fraktor-added: negative control for a replay that keeps its admission after its progress was refused.
  run retainedAdmissionTest = init.then(requestReplay).then(requestSystemTerminate).then(beginPluginDrain)
    .then(refuseDelivery(false)).then(all { state' = state, lastAction' = FinishSystemTerminate })
    .expect(drained(state) and state.phase == DrainingPlugins)

  // fraktor-added: negative control for a second admission check behind the lookup, which abandons the replay.
  run abandonedReplayTest = init.then(requestReplay).then(requestSystemTerminate).then(beginPluginDrain)
    .then(all { state' = { ...state, calls: state.calls.set(1, Completed) }, lastAction' = ReadHighest })
    .expect(drained(state))

  // fraktor-added: negative control for an admission that covers only the open storage calls.
  run releasedBetweenBatchesTest = init.then(requestReplay).then(readHighest).then(finishFirstBatch)
    .then(requestSystemTerminate)
    .then(all { state' = { ...state, phase: Terminated }, lastAction' = BeginPluginDrain })
    .expect(not(terminationLosesNoAcceptedCall))

  // fraktor-added: the next incarnation of the store cleans up after a save that fails behind the restart.
  run restartedStoreCleanupTest = init.then(submitCall(1)).then(startCall(1)).then(restartStore).then(failAfterRestart)
    .expect(invariant and not(drained(state)))
    .then(finishCleanup).then(endWithRetainedLetter).expect(invariant and state.phase == Terminated)

  // fraktor-added: negative control for a failure that ends with the incarnation that started the save.
  run lostRestartFailureTest = init.then(submitCall(1)).then(startCall(1)).then(restartStore)
    .then(all { state' = { ...state, phase: Discarding, calls: state.calls.set(1, Completed) }, lastAction' = FailAfterRestart })
    .expect(drained(state))

  // fraktor-added: a refused cleanup token must not strand its original admission.
  run fullMailboxCleanupTest = init.then(submitCall(1)).then(startCall(1)).then(retryCleanup)
    .then(finishCleanup).then(endWithRetainedLetter).expect(invariant and state.phase == Terminated)

  // fraktor-added: negative control for treating overflow as the end of cleanup.
  run lostCleanupRetryTest = init.then(submitCall(1)).then(startCall(1))
    .then(all { state' = { ...state, phase: Discarding, calls: state.calls.set(1, Completed) }, lastAction' = RetryCleanup })
    .expect(drained(state))

  // fraktor-added: a full mailbox must drain even when the second call returns first.
  run fullMailboxDrainTest = init.then(fillMailbox).then(stopWithFullMailbox).then(dispatchQueued)
    .then(completeCall(2)).expect(invariant and not(drained(state)))
    .then(completeCall(1)).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: a refused constructor leaves no waiter for a full mailbox.
  run fullMailboxFailedStartTest = init.then(fillMailbox).then(stopWithFullMailbox)
    .then(rejectFullStart(false)).expect(invariant and state.phase == Terminated)

  // fraktor-added: a panic in the constructor also retires the full mailbox.
  run fullMailboxPanicTest = init.then(fillMailbox).then(stopWithFullMailbox)
    .then(rejectFullStart(true)).expect(invariant and state.phase == Terminated)

  // fraktor-added: negative control for losing the marker and waiting forever after both returns.
  run lostFullMailboxBarrierTest = init.then(fillMailbox).then(stopWithFullMailbox).then(dispatchQueued)
    .then(completeCall(2)).then(completeCall(1))
    .then(all { state' = state, lastAction' = FinishSystemTerminate })
    .expect(drained(state) and state.phase == DrainingPlugins)

  // fraktor-added: a marker that overtakes both requests must not close admission.
  run priorityMailboxDrainTest = init.then(fillPriorityMailbox).then(stopWithPriorityMailbox).then(dispatchPastMarker)
    .then(completeCall(2)).expect(invariant and not(drained(state)))
    .then(completeCall(1)).then(finishSystemTerminate).expect(invariant and state.phase == Terminated)

  // fraktor-added: a refused constructor retires the marker of a priority mailbox.
  run priorityMailboxFailedStartTest = init.then(fillPriorityMailbox).then(stopWithPriorityMailbox)
    .then(rejectFullStart(false)).expect(invariant and state.phase == Terminated)

  // fraktor-added: a panicking constructor retires it as well.
  run priorityMailboxPanicTest = init.then(fillPriorityMailbox).then(stopWithPriorityMailbox)
    .then(rejectFullStart(true)).expect(invariant and state.phase == Terminated)

  // fraktor-added: negative control for closing admission at a marker that overtook both requests.
  run overtakenRequestsTest = init.then(fillPriorityMailbox).then(stopWithPriorityMailbox)
    .then(all { state' = { ...state, phase: Terminated }, lastAction' = DispatchPastMarker })
    .expect(not(terminationLosesNoAcceptedCall))

  // fraktor-added: stop with the failure still queued and keep the dead letter through termination.
  run discardQueuedFailureTest = init.then(submitCall(1)).then(startCall(1)).then(queueFailureBeforeStop)
    .then(retainDeadLetter).then(endWithRetainedLetter).expect(invariant and state.phase == Terminated)

  // fraktor-added: a late failure cannot re-open a stopped store's cleanup queue.
  run discardLateFailureTest = init.then(submitCall(1)).then(startCall(1)).then(stopBeforeFailure)
    .then(retainDeadLetter).then(endWithRetainedLetter).expect(invariant and state.phase == Terminated)

  // fraktor-added: a queued failure wrongly transfers the cleanup obligation to diagnostics.
  run pinnedQueuedFailureTest = init.then(submitCall(1)).then(startCall(1)).then(queueFailureBeforeStop)
    .then(retainDeadLetter)
    .then(all { state' = { ...state, phase: DrainingPlugins }, lastAction' = EndWithRetainedLetter })
    .expect(not(retainedLetterCannotBlock))

  // fraktor-added: a late callback wrongly acquires an obligation after stop.
  run pinnedLateFailureTest = init.then(submitCall(1)).then(startCall(1)).then(stopBeforeFailure)
    .then(retainDeadLetter)
    .then(all { state' = { ...state, phase: DrainingPlugins }, lastAction' = EndWithRetainedLetter })
    .expect(not(retainedLetterCannotBlock))

  // fraktor-added: a successful factory must serve the request queued before shutdown.
  run pendingStartTest = init.then(queueDuringStartup).then(stopDuringStartup).then(factoryReady)
    .expect(invariant and not(drained(state))).then(completeCall(1)).then(finishSystemTerminate).expect(invariant)

  // fraktor-added: death watch retires a failed startup.
  run failedStartTest = init.then(queueDuringStartup).then(stopDuringStartup).then(factoryFailed(false))
    .expect(invariant and state.phase == Terminated)

  // fraktor-added: unwinding the factory must release the same pending entry.
  run panickingStartTest = init.then(queueDuringStartup).then(stopDuringStartup).then(factoryFailed(true))
    .expect(invariant and state.phase == Terminated)

  // fraktor-added: negative control for losing a queued call when registration closes too early.
  run lostPendingCallTest = init.then(queueDuringStartup).then(stopDuringStartup)
    .then(all { state' = { ...state, phase: Terminated }, lastAction' = FactoryReady })
    .expect(not(terminationLosesNoAcceptedCall))

  // fraktor-added: negative control for retaining a failed factory in the hook.
  run strandedFactoryTest = init.then(queueDuringStartup).then(stopDuringStartup)
    .then(all { state' = { ...state, calls: state.calls.set(1, Rejected) }, lastAction' = FactoryFailed({ panics: false }) })
    .expect(state.phase == WaitingForFactory)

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
