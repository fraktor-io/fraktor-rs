// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The dispatcher that a system finds by its id, used as an execution context (#1750).
// The type of the dispatcher decides where a task runs. An alias leads to the dispatcher it
// names. A dispatcher of the calling thread never uses an executor, and the built-in
// dispatchers have their own ones, whether or not an actor has used them before.
//
// Each lookup of a pinned dispatcher gives a new one of one thread. Its first task makes the
// executor. The end of a task that leaves nobody behind schedules the shutdown, and only
// that shutdown takes the executor away. A handle that is let go changes nothing (#3051).
//
// `made` and `shutdowns` count the executors of the pinned dispatchers.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:149-198, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:263-308, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:380-407, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-305, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-139, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:172-262, actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:283-310
// Differences: none.
module named_execution_context_contract {
  // fraktor-added: bound of the executors in one run of the model.
  pure val MAX_MADE = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:263-285
  type DispatcherType = NoType | DefaultType | ForkJoinType | PinnedType | BalancingType | ManualType | CallingType

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:149-198
  type DispatcherId =
    | NoId
    | DefaultId
    | PooledId
    | AliasToPooledId
    | CallingId
    | CallingWithSlotId
    | DefaultCallingId
    | InternalId
    | BlockingIoId
    | PinnedId
    | UnknownId

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-198
  type Target =
    | NotLookedUp
    | CallingThread
    | DefaultContext
    | PoolSlot
    | BuiltinSlot
    | DefaultFallbackSlot
    | PinnedDedicated
    | NoExecutor
    | NotConfigured

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  type Task = NoTask | Queued | Running

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:107-110
  type Schedule = Unscheduled | Scheduled | Rescheduled

  // fraktor-added: one record for what a caller, its executors and its scheduler can see.
  type State = {
    hasBuiltinActor: bool,
    lookup: DispatcherId,
    target: Target,
    isHeld: bool,
    task: Task,
    schedule: Schedule,
    made: int,
    shutdowns: int,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  pure val initial: State = {
    hasBuiltinActor: false,
    lookup: NoId,
    target: NotLookedUp,
    isHeld: false,
    task: NoTask,
    schedule: Unscheduled,
    made: 0,
    shutdowns: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:263-285
  pure def selectExecutionContextTarget(
    kind: DispatcherType,
    isDefault: bool,
    hasSlot: bool,
    hasBuiltinFactory: bool,
    hasDefaultFactory: bool,
    hasPool: bool,
  ): Target =
    if (kind == CallingType) CallingThread
    else if (isDefault) DefaultContext
    else if (hasSlot) PoolSlot
    else if (kind == PinnedType) PinnedDedicated
    else if (kind == ManualType or not(hasPool)) NoExecutor
    else if (hasBuiltinFactory) BuiltinSlot
    else if (hasDefaultFactory) DefaultFallbackSlot
    else NoExecutor

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:159-198
  pure def targetOf(id: DispatcherId): Target =
    match id {
      | NoId => NotLookedUp
      | DefaultId => selectExecutionContextTarget(DefaultType, true, false, false, false, true)
      | PooledId => selectExecutionContextTarget(ForkJoinType, false, true, false, false, true)
      | AliasToPooledId => selectExecutionContextTarget(ForkJoinType, false, true, false, false, true)
      | CallingId => selectExecutionContextTarget(CallingType, false, false, false, false, true)
      | CallingWithSlotId => selectExecutionContextTarget(CallingType, false, true, false, false, true)
      | DefaultCallingId => selectExecutionContextTarget(CallingType, true, false, false, false, true)
      | InternalId => selectExecutionContextTarget(ForkJoinType, false, false, true, false, true)
      | BlockingIoId => selectExecutionContextTarget(ForkJoinType, false, false, true, false, true)
      | PinnedId => selectExecutionContextTarget(PinnedType, false, false, false, false, true)
      | UnknownId => NotConfigured
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:149
  pure def lookedUp(s: State, id: DispatcherId): State = { ...s, lookup: id, target: targetOf(id) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-66
  pure def isLive(s: State): bool = s.made > s.shutdowns

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  pure def submitted(s: State): State =
    { ...s, task: Queued, made: if (isLive(s)) s.made else s.made + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:227-262
  pure def finished(s: State): State =
    { ...s, task: NoTask, schedule: if (s.schedule == Unscheduled) Scheduled else Rescheduled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  pure def fired(s: State): State =
    match s.schedule {
      | Rescheduled => { ...s, schedule: Scheduled }
      | _ => { ...s, schedule: Unscheduled, shutdowns: if (s.task == NoTask) s.made else s.shutdowns }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:149
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:307
  action spawnOnBuiltin: bool = all {
    not(state.hasBuiltinActor),
    state' = { ...state, hasBuiltinActor: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:178-182
  action lookupDefault: bool = state' = lookedUp(state, DefaultId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:199-203
  action lookupPooled: bool = state' = lookedUp(state, PooledId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:205-209
  action lookupAliasToPooled: bool = state' = lookedUp(state, AliasToPooledId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
  action lookupCalling: bool = state' = lookedUp(state, CallingId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
  action lookupCallingWithSlot: bool = state' = lookedUp(state, CallingWithSlotId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
  action lookupDefaultCalling: bool = state' = lookedUp(state, DefaultCallingId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:641-651
  action lookupInternal: bool = state' = lookedUp(state, InternalId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:653-662
  action lookupBlockingIo: bool = state' = lookedUp(state, BlockingIoId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:398-404
  action lookupPinned: bool = state' = lookedUp(state, PinnedId)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:172-176
  action lookupUnknown: bool = state' = lookedUp(state, UnknownId)

  // fraktor-added: one lookup of any dispatcher, so that the walks also reach the pinned ones.
  action lookup: bool = any {
    lookupDefault,
    lookupPooled,
    lookupAliasToPooled,
    lookupCalling,
    lookupCallingWithSlot,
    lookupDefaultCalling,
    lookupInternal,
    lookupBlockingIo,
    lookupPinned,
    lookupUnknown,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:398-404
  action openPinned: bool = all {
    not(state.isHeld),
    state.task == NoTask,
    state.schedule == Unscheduled,
    state.made < MAX_MADE,
    state' = { ...state, isHeld: true },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-218
  action submitTask: bool = all {
    state.isHeld,
    state.task == NoTask,
    isLive(state) or state.made < MAX_MADE,
    state' = submitted(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64
  action startTask: bool = all { state.task == Queued, state' = { ...state, task: Running } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:262
  action finishTask: bool = all { state.task == Running, state' = finished(state) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:227-260
  action dropPinned: bool = all { state.isHeld, state' = { ...state, isHeld: false } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  action timeout: bool = all { state.schedule != Unscheduled, state' = fired(state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    spawnOnBuiltin,
    lookup,
    openPinned,
    submitTask,
    startTask,
    finishTask,
    dropPinned,
    timeout,
  }

  // fraktor-added: negative control, a built-in dispatcher that no actor has used has no executor.
  action mutantSkipBuiltinFactory: bool = all {
    not(state.hasBuiltinActor),
    state' = { ...state, lookup: InternalId, target: NoExecutor },
  }

  // fraktor-added: negative control, an executor goes before the calling thread.
  action mutantSlotBeforeCallingThread: bool =
    state' = { ...state, lookup: CallingWithSlotId, target: PoolSlot }

  // fraktor-added: negative control, a pinned dispatcher is no execution context.
  action mutantRejectPinned: bool =
    state' = { ...state, lookup: PinnedId, target: NoExecutor }

  // fraktor-added: negative control, the last handle takes the executor along at once.
  action mutantDropShutsDown: bool = all {
    state.isHeld,
    isLive(state),
    state' = { ...state, isHeld: false, shutdowns: state.made },
  }

  // fraktor-added: negative control, the shutdown does not see the task that waits or runs.
  action mutantTimeoutForgetsTheTask: bool = all {
    state.task != NoTask,
    state.schedule == Scheduled,
    state' = { ...state, schedule: Unscheduled, shutdowns: state.made },
  }

  // fraktor-added: negative control, the shutdown leaves the idle executor.
  action mutantTimeoutKeepsTheThread: bool = all {
    state.task == NoTask,
    state.schedule == Scheduled,
    state' = { ...state, schedule: Unscheduled },
  }

  // fraktor-added: the walks of `mutantSkipBuiltinFactory`.
  action mutantStepSkipBuiltinFactory: bool = any { step, mutantSkipBuiltinFactory }

  // fraktor-added: the walks of `mutantSlotBeforeCallingThread`.
  action mutantStepSlotBeforeCallingThread: bool = any { step, mutantSlotBeforeCallingThread }

  // fraktor-added: the walks of `mutantRejectPinned`.
  action mutantStepRejectPinned: bool = any { step, mutantRejectPinned }

  // fraktor-added: the walks of `mutantDropShutsDown`.
  action mutantStepDropShutsDown: bool = any { step, mutantDropShutsDown }

  // fraktor-added: the walks of `mutantTimeoutForgetsTheTask`.
  action mutantStepTimeoutForgetsTheTask: bool = any { step, mutantTimeoutForgetsTheTask }

  // fraktor-added: the walks of `mutantTimeoutKeepsTheThread`.
  action mutantStepTimeoutKeepsTheThread: bool = any { step, mutantTimeoutKeepsTheThread }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
  val callingThreadAlwaysInline: bool =
    state.lookup.in(Set(CallingId, CallingWithSlotId, DefaultCallingId)) implies state.target == CallingThread

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:307
  val builtinIndependentOfOrder: bool =
    state.lookup.in(Set(InternalId, BlockingIoId)) implies state.target == BuiltinSlot

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:205-209
  val aliasMatchesPooled: bool = state.lookup == AliasToPooledId implies state.target == PoolSlot

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:380-404
  val pinnedRunsDedicated: bool = state.lookup == PinnedId implies state.target == PinnedDedicated

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  val taskKeepsItsExecutor: bool = state.task != NoTask implies isLive(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:227-260
  val onlyTheTimeoutShutsDown: bool = and {
    isLive(state) and state.task == NoTask implies state.schedule != Unscheduled,
    state.schedule != Unscheduled implies isLive(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
  val callingThreadPrecedence: bool =
    tuples(Bool, Bool, Bool, Bool, Bool).forall(((isDefault, hasSlot, hasBuiltin, hasDefault, hasPool)) =>
      selectExecutionContextTarget(CallingType, isDefault, hasSlot, hasBuiltin, hasDefault, hasPool) == CallingThread
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:263-285
  val explicitSlotPrecedence: bool =
    Set(NoType, DefaultType, ForkJoinType, PinnedType, BalancingType, ManualType).forall(kind =>
      tuples(Bool, Bool, Bool).forall(((hasBuiltin, hasDefault, hasPool)) =>
        selectExecutionContextTarget(kind, false, true, hasBuiltin, hasDefault, hasPool) == PoolSlot
      )
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:641-662
  val builtinFactoryPrecedence: bool =
    Set(NoType, DefaultType, ForkJoinType, BalancingType).forall(kind =>
      Bool.forall(hasDefault => selectExecutionContextTarget(kind, false, false, true, hasDefault, true) == BuiltinSlot)
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:149-198
  val invariant: bool = and {
    callingThreadAlwaysInline,
    builtinIndependentOfOrder,
    aliasMatchesPooled,
    pinnedRunsDedicated,
    taskKeepsItsExecutor,
    onlyTheTimeoutShutsDown,
    callingThreadPrecedence,
    explicitSlotPrecedence,
    builtinFactoryPrecedence,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:133-136
  run builtinBeforeSpawnTest = init
    .then(lookupInternal).expect(state.target == BuiltinSlot and invariant)
    .then(lookupBlockingIo).expect(state.target == BuiltinSlot and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:307
  run builtinAfterSpawnTest = init
    .then(spawnOnBuiltin).then(lookupInternal).expect(state.target == BuiltinSlot and invariant)
    .then(lookupBlockingIo).expect(state.target == BuiltinSlot and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:248
  run callingThreadPrecedenceTest = init
    .then(lookupCalling).expect(state.target == CallingThread and invariant)
    .then(lookupCallingWithSlot).expect(state.target == CallingThread and invariant)
    .then(lookupDefaultCalling).expect(state.target == CallingThread and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:199-215
  run aliasAndUnknownTest = init
    .then(lookupPooled).expect(state.target == PoolSlot and invariant)
    .then(lookupAliasToPooled).expect(state.target == PoolSlot and invariant)
    .then(lookupUnknown).expect(state.target == NotConfigured and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala:257-262
  run pinnedDedicatedTest = init.then(lookupPinned).expect(state.target == PinnedDedicated and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala:283-310
  run theTimeoutShutsDownAndLaterWorkMakesTheExecutorAgainTest = init
    .then(openPinned).expect(state.made == 0)
    .then(submitTask).then(startTask).then(finishTask).expect(isLive(state) and state.schedule == Scheduled and invariant)
    .then(timeout).expect(state.shutdowns == 1 and invariant)
    .then(submitTask).expect(state.made == 2 and isLive(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:227-305
  run aDroppedHandleLeavesTheExecutorToTheTimeoutTest = init
    .then(openPinned).then(submitTask).then(startTask).then(finishTask)
    .then(dropPinned).expect(isLive(state) and state.shutdowns == 0 and invariant)
    .then(timeout).expect(not(isLive(state)) and state.shutdowns == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:208-262
  run aTaskOutlivesTheHandleTest = init
    .then(openPinned).then(submitTask).then(dropPinned).expect(isLive(state) and invariant)
    .then(startTask).then(finishTask).expect(isLive(state) and state.schedule == Scheduled and invariant)
    .then(timeout).expect(state.shutdowns == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:287-305
  run aTaskInFlightPutsTheShutdownOffTest = init
    .then(openPinned).then(submitTask).then(startTask).then(finishTask).then(submitTask)
    .then(timeout).expect(isLive(state) and state.schedule == Unscheduled and invariant)
    .then(startTask).then(finishTask).expect(state.schedule == Scheduled and invariant)

  // fraktor-added: the negative control breaks the order independence.
  run mutantSkipBuiltinFactoryTest = init.then(mutantSkipBuiltinFactory).expect(not(builtinIndependentOfOrder))

  // fraktor-added: the negative control leaves the calling thread.
  run mutantSlotBeforeCallingThreadTest = init.then(mutantSlotBeforeCallingThread).expect(not(callingThreadAlwaysInline))

  // fraktor-added: the negative control refuses a pinned dispatcher.
  run mutantRejectPinnedTest = init.then(mutantRejectPinned).expect(not(pinnedRunsDedicated))

  // fraktor-added: the negative control leaves a shutdown for an executor that is gone.
  run mutantDropShutsDownTest = init
    .then(openPinned).then(submitTask).then(startTask).then(finishTask)
    .then(mutantDropShutsDown).expect(not(onlyTheTimeoutShutsDown))

  // fraktor-added: the negative control takes the executor of a waiting task.
  run mutantTimeoutForgetsTheTaskTest = init
    .then(openPinned).then(submitTask).then(startTask).then(finishTask).then(submitTask)
    .then(mutantTimeoutForgetsTheTask).expect(not(taskKeepsItsExecutor))

  // fraktor-added: the negative control leaves an idle executor for good.
  run mutantTimeoutKeepsTheThreadTest = init
    .then(openPinned).then(submitTask).then(startTask).then(finishTask)
    .then(mutantTimeoutKeepsTheThread).expect(not(onlyTheTimeoutShutsDown))
}
