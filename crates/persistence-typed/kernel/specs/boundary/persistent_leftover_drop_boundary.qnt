// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between the end of an incarnation of a persistent actor and the drops of what waits in
// it: the commands in its internal stash, the events and the callback of an open write, the states
// before and after that write (#3933), and the unstashes that its aggregate has asked for (#3906).
//
// Pekko leaves such values to the garbage collector, and clears the stash at `PostStop` only to be
// friendly to it. Rust drops them on the thread that ends the incarnation, and a `Drop` of the user
// may panic. Every value of this model does. A queue that dropped its values in one go would end the
// process with the second panic, and the first one alone would keep `PostStop` from the signal
// handler, or a restart from its end.
//
// An unstash owns the function of the user that each message passes through. It goes from the scope,
// in which the code of the aggregate runs, to the actor, and waits there for the end of an open write.
// It goes when its last message has gone, when the aggregate leaves the signal unhandled for which it
// asked, or with the incarnation.
//
// So each value is dropped by itself, and its panic stays inside. The actor ends or restarts as if no
// drop had failed.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-215, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-478
// Differences: a value may fail as it is dropped, which the garbage collector never does. The unstash of
// Pekko's user stash has no function of the user. The effector takes one from the typed `StashBuffer`.
module persistent_leftover_drop_rules {
  // fraktor-added: the two kinds of persistent actors, which share the stash.
  type Kind = EventSourced | StateSourced

  // fraktor-added: what the actor shows outside, and what the history of the walk asks of it. `sent` counts the
  // commands that own a value, and `failures` the failures that ended an incarnation. `leftAlone` is how
  // many commands waited when the last backoff began. `asked` counts the unstashes that the aggregate has
  // asked for, and `pending` those that the actor still holds.
  type Contract = {
    kind: Kind,
    isWriting: bool,
    hasWritten: bool,
    isBackingOff: bool,
    hasEnded: bool,
    endedInBackoff: bool,
    sent: int,
    waiting: int,
    leftAlone: int,
    failures: int,
    droppedCommands: int,
    droppedWrites: int,
    droppedTallies: int,
    asked: int,
    pending: int,
    droppedUnstashes: int,
    preRestarts: int,
    postStops: int,
    parentTold: int,
    watcherTold: int,
    errors: int,
    othersRun: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740
  // fraktor-added: an event-sourced write of the walk holds two events and a callback, and a state-sourced one
  // a callback alone.
  pure def valuesOfWrite(kind: Kind): int = if (kind == EventSourced) 3 else 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:733
  // fraktor-added: the state before the write and the one after it, each of which owns a value.
  pure val STATES_OF_WRITE: int = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // fraktor-added: two unstashes at a time, because the second panic ends the process.
  pure val UNSTASHES_OF_ASK: int = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171
  // fraktor-added: a command waits or was dropped once, and none waits in an actor that has ended.
  pure def everyCommandGoesOnce(c: Contract): bool = and {
    c.sent == c.waiting + c.droppedCommands,
    c.hasEnded implies c.waiting == 0,
  }

  // fraktor-added: all values of a write go with it, and none before.
  pure def everyWriteGoesWhole(c: Contract): bool =
    c.droppedWrites == (if (c.hasWritten and not(c.isWriting)) valuesOfWrite(c.kind) else 0)

  // fraktor-added: both states go with the write.
  pure def bothStatesGo(c: Contract): bool =
    c.droppedTallies == (if (c.hasWritten and not(c.isWriting)) STATES_OF_WRITE else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: an unstash waits or was dropped once, and only an open write lets one wait.
  pure def everyUnstashGoesOnce(c: Contract): bool = and {
    c.asked == c.pending + c.droppedUnstashes,
    c.pending > 0 implies c.isWriting,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  pure def backoffKeepsCommands(c: Contract): bool = c.isBackingOff implies c.waiting == c.leftAlone

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353
  pure def everyFailureIsSeen(c: Contract): bool = c.preRestarts == c.failures

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  // fraktor-added: a supervisor that waits for the restart keeps `PostStop` for the actor that follows.
  pure def postStopRunsOnce(c: Contract): bool =
    c.postStops == (if (c.hasEnded and not(c.endedInBackoff)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def endIsTold(c: Contract): bool = and {
    c.parentTold == (if (c.hasEnded) 1 else 0),
    c.watcherTold == (if (c.hasEnded) 1 else 0),
  }

  // fraktor-added: the panic of a drop reaches no log.
  pure def noPanicIsAnError(c: Contract): bool = c.errors == 0

  // fraktor-added: the end of one actor never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all ten rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyCommandGoesOnce(c),
    everyWriteGoesWhole(c),
    bothStatesGo(c),
    everyUnstashGoesOnce(c),
    backoffKeepsCommands(c),
    everyFailureIsSeen(c),
    postStopRunsOnce(c),
    endIsTold(c),
    noPanicIsAnError(c),
    systemGoesOn(c),
  }
}

module persistent_leftover_drop_boundary {
  import persistent_leftover_drop_rules.*

  // fraktor-added: two commands, because the second panic ends the process.
  pure val MAX_WAITING: int = 2

  // fraktor-added: bound of the failures in one walk.
  pure val MAX_FAILURES: int = 2

  // fraktor-added: bound of the unstashes in one walk.
  pure val MAX_ASKED: int = 4

  // fraktor-added: where the actor is. `Recovering` and `Writing` wait for the store, and `BackingOff` for the restart.
  type Phase = Unstarted | Recovering | Writing | BackingOff | Ended

  // fraktor-added: the input that a replay gives to the actor, to its parent or to its store.
  type Action = Init | Start({ kind: Kind, keepsCommands: bool }) | Keep | FailNext | BeginWrite({ usesUnstashes: bool }) | Ask({ isHandled: bool }) | Quit({ clearsStash: bool }) | Answer | FailStore | Stop | Rest

  // fraktor-added: the actor and what the system has shown of it. With `keepsCommands` a failure of the store
  // leads to a backoff. `failsNext` tells that the oldest command waits for its handler to fail.
  type State = {
    kind: Kind,
    keepsCommands: bool,
    phase: Phase,
    failsNext: bool,
    hasWritten: bool,
    endedInBackoff: bool,
    sent: int,
    waiting: int,
    leftAlone: int,
    failures: int,
    droppedCommands: int,
    droppedWrites: int,
    droppedTallies: int,
    asked: int,
    pending: int,
    droppedUnstashes: int,
    preRestarts: int,
    postStops: int,
    parentTold: int,
    watcherTold: int,
    errors: int,
    asksStore: bool,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: no actor yet.
  pure val initial: State = {
    kind: EventSourced,
    keepsCommands: false,
    phase: Unstarted,
    failsNext: false,
    hasWritten: false,
    endedInBackoff: false,
    sent: 0,
    waiting: 0,
    leftAlone: 0,
    failures: 0,
    droppedCommands: 0,
    droppedWrites: 0,
    droppedTallies: 0,
    asked: 0,
    pending: 0,
    droppedUnstashes: 0,
    preRestarts: 0,
    postStops: 0,
    parentTold: 0,
    watcherTold: 0,
    errors: 0,
    asksStore: false,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    kind: s.kind,
    isWriting: s.phase == Writing,
    hasWritten: s.hasWritten,
    isBackingOff: s.phase == BackingOff,
    hasEnded: s.phase == Ended,
    endedInBackoff: s.endedInBackoff,
    sent: s.sent,
    waiting: s.waiting,
    leftAlone: s.leftAlone,
    failures: s.failures,
    droppedCommands: s.droppedCommands,
    droppedWrites: s.droppedWrites,
    droppedTallies: s.droppedTallies,
    asked: s.asked,
    pending: s.pending,
    droppedUnstashes: s.droppedUnstashes,
    preRestarts: s.preRestarts,
    postStops: s.postStops,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    errors: s.errors,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740
  // fraktor-added: an incarnation that ends drops what its open write holds.
  pure def writeDropped(s: State): State =
    if (s.phase != Writing) s
    else {
      ...s,
      droppedWrites: s.droppedWrites + valuesOfWrite(s.kind),
      droppedTallies: s.droppedTallies + STATES_OF_WRITE,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171
  pure def stashDropped(s: State): State = { ...s, waiting: 0, failsNext: false, droppedCommands: s.droppedCommands + s.waiting }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: an incarnation that ends drops the unstashes that it still holds.
  pure def unstashesDropped(s: State): State = { ...s, pending: 0, droppedUnstashes: s.droppedUnstashes + s.pending }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // fraktor-added: the aggregate asks for unstashes that go at once. Either their messages have gone, or nobody
  // will hand out the rest.
  pure def usedUp(s: State): State =
    { ...s, asked: s.asked + UNSTASHES_OF_ASK, droppedUnstashes: s.droppedUnstashes + UNSTASHES_OF_ASK }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353
  // fraktor-added: `PreRestart` reaches the incarnation that failed. The unstashes go with it, also when the
  // commands wait for the restart.
  pure def failed(s: State): State = {
    val gone = unstashesDropped(writeDropped(s))
    { ...gone, failures: s.failures + 1, preRestarts: s.preRestarts + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  // fraktor-added: the actor starts anew with an empty stash, and asks the store again.
  pure def restarted(s: State): State = {
    val cleared = stashDropped(failed(s))
    { ...cleared, phase: Recovering, asksStore: true }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // fraktor-added: the stash waits for the restart, too.
  pure def backingOff(s: State): State = { ...failed(s), phase: BackingOff, asksStore: false, leftAlone: s.waiting }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  // fraktor-added: the store does not hear of the end, and keeps an open call.
  pure def stopped(s: State): State = {
    val cleared = stashDropped(unstashesDropped(writeDropped(s)))
    {
      ...cleared,
      phase: Ended,
      endedInBackoff: s.phase == BackingOff,
      postStops: s.postStops + (if (s.phase == BackingOff) 0 else 1),
      parentTold: s.parentTold + 1,
      watcherTold: s.watcherTold + 1,
    }
  }

  // fraktor-added: sets the state and the label of a replay.
  action take(a: Action, s: State): bool = all { state' = s, lastAction' = a }

  // fraktor-added: no actor yet.
  action init: bool = take(Init, initial)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106
  // fraktor-added: the first call to the store stays open.
  action start(kind: Kind, keepsCommands: bool): bool = all {
    state.phase == Unstarted,
    take(Start({ kind: kind, keepsCommands: keepsCommands }), { ...state, kind: kind, keepsCommands: keepsCommands, phase: Recovering, asksStore: true }),
  }

  // fraktor-added: an actor of any kind starts.
  action startAny: bool = {
    nondet kind = Set(EventSourced, StateSourced).oneOf()
    nondet keepsCommands = Bool.oneOf()
    start(kind, keepsCommands)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:54-72
  // fraktor-added: a command that owns a value waits behind the open call.
  action keep: bool = all {
    state.phase.in(Set(Recovering, Writing)),
    state.waiting < MAX_WAITING,
    take(Keep, { ...state, sent: state.sent + 1, waiting: state.waiting + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  // fraktor-added: a command whose handler fails waits before all others.
  action failNext: bool = all {
    state.phase == Recovering,
    state.waiting == 0,
    not(state.failsNext),
    take(FailNext, { ...state, failsNext: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740
  // fraktor-added: the actor recovers and starts a write. This comes before every drop that panics, because the
  // recovery and the writes before it drop states as well. An aggregate that `usesUnstashes` handles the
  // messages of two of them before the write. Their panics leave the actor alone.
  action beginWrite(usesUnstashes: bool): bool = all {
    state.phase == Recovering,
    state.waiting == 0,
    not(state.failsNext),
    state.failures == 0,
    take(
      BeginWrite({ usesUnstashes: usesUnstashes }),
      { ...(if (usesUnstashes) usedUp(state) else state), phase: Writing, hasWritten: true },
    ),
  }

  // fraktor-added: either kind of write begins.
  action beginAnyWrite: bool = {
    nondet usesUnstashes = Bool.oneOf()
    beginWrite(usesUnstashes)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-215
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // fraktor-added: a message adapter fails during the write, and the signal handler of the aggregate asks for
  // unstashes. They wait for the end of the write. If the handler leaves the signal unhandled nevertheless,
  // they go at once.
  action ask(isHandled: bool): bool = all {
    state.phase == Writing,
    state.pending == 0,
    state.asked < MAX_ASKED,
    take(
      Ask({ isHandled: isHandled }),
      if (isHandled) { ...state, asked: state.asked + UNSTASHES_OF_ASK, pending: UNSTASHES_OF_ASK } else usedUp(state),
    ),
  }

  // fraktor-added: the aggregate handles the signal or not.
  action askAny: bool = {
    nondet isHandled = Bool.oneOf()
    ask(isHandled)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the actor recovers, and a command asks for unstashes and stops the actor. The oldest message
  // of the stash goes to the dead letters, unless the command clears the stash before.
  action quit(clearsStash: bool): bool = all {
    state.phase == Recovering,
    state.waiting == 0,
    not(state.failsNext),
    state.failures == 0,
    take(Quit({ clearsStash: clearsStash }), { ...stopped(usedUp(state)), asksStore: false }),
  }

  // fraktor-added: with a stash that still holds messages, and with an empty one.
  action quitAny: bool = {
    nondet clearsStash = Bool.oneOf()
    quit(clearsStash)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  // fraktor-added: the store answers the recovery, and the handler of the oldest command fails.
  action answer: bool = all {
    state.phase == Recovering,
    state.failsNext,
    state.failures < MAX_FAILURES,
    take(Answer, restarted(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:860-866
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:266-291
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:334-354
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:124-141
  action failStore: bool = all {
    state.phase.in(Set(Recovering, Writing)),
    state.failures < MAX_FAILURES,
    take(FailStore, if (state.keepsCommands) backingOff(state) else restarted(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the parent stops the actor.
  action stop: bool = all {
    state.phase.in(Set(Recovering, Writing, BackingOff)),
    take(Stop, stopped(state)),
  }

  // fraktor-added: stutters once the actor has ended.
  action rest: bool = all { state.phase == Ended, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { startAny, keep, failNext, beginAnyWrite, askAny, quitAny, answer, failStore, stop, rest }

  // fraktor-added: `everyCommandGoesOnce` of the contract in the current state.
  val everyCommandGoesOnceNow: bool = everyCommandGoesOnce(view(state))

  // fraktor-added: `everyWriteGoesWhole` of the contract in the current state.
  val everyWriteGoesWholeNow: bool = everyWriteGoesWhole(view(state))

  // fraktor-added: `bothStatesGo` of the contract in the current state.
  val bothStatesGoNow: bool = bothStatesGo(view(state))

  // fraktor-added: `everyUnstashGoesOnce` of the contract in the current state.
  val everyUnstashGoesOnceNow: bool = everyUnstashGoesOnce(view(state))

  // fraktor-added: `backoffKeepsCommands` of the contract in the current state.
  val backoffKeepsCommandsNow: bool = backoffKeepsCommands(view(state))

  // fraktor-added: `everyFailureIsSeen` of the contract in the current state.
  val everyFailureIsSeenNow: bool = everyFailureIsSeen(view(state))

  // fraktor-added: `postStopRunsOnce` of the contract in the current state.
  val postStopRunsOnceNow: bool = postStopRunsOnce(view(state))

  // fraktor-added: `endIsTold` of the contract in the current state.
  val endIsToldNow: bool = endIsTold(view(state))

  // fraktor-added: `noPanicIsAnError` of the contract in the current state.
  val noPanicIsAnErrorNow: bool = noPanicIsAnError(view(state))

  // fraktor-added: `systemGoesOn` of the contract in the current state.
  val systemGoesOnNow: bool = systemGoesOn(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractHolds(view(state)),
    state.phase.in(Set(Recovering, Writing)) implies state.asksStore,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242
  // fraktor-added: two commands wait at a restart, and two at the stop.
  run eventRestartsAndStopsTest = init
    .then(start(EventSourced, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(keep)
    .then(keep)
    .then(stop)
    .expect(state.droppedCommands == 4 and state.preRestarts == 1 and state.postStops == 1)
    .expect(state.parentTold == 1 and state.watcherTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  run eventHandlerFailsTest = init
    .then(start(EventSourced, false))
    .then(failNext)
    .then(keep)
    .then(keep)
    .then(answer)
    .then(keep)
    .then(stop)
    .expect(state.droppedCommands == 3 and state.preRestarts == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242
  // fraktor-added: the write goes at the end of the actor, with the commands behind it.
  run eventStopsInWriteTest = init
    .then(start(EventSourced, false))
    .then(beginWrite(false))
    .then(keep)
    .then(keep)
    .then(stop)
    .expect(state.droppedWrites == 3 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  // fraktor-added: the write fails, and goes at the restart.
  run eventRestartsInWriteTest = init
    .then(start(EventSourced, false))
    .then(beginWrite(false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 3 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  run eventStopsInBackoffTest = init
    .then(start(EventSourced, true))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedCommands == 2 and state.postStops == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // fraktor-added: the write goes at once, and the commands behind it wait.
  run eventWriteFailsIntoBackoffTest = init
    .then(start(EventSourced, true))
    .then(beginWrite(false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 3 and state.droppedCommands == 2 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171
  // fraktor-added: two commands wait at a restart, and two at the stop.
  run stateRestartsAndStopsTest = init
    .then(start(StateSourced, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(keep)
    .then(keep)
    .then(stop)
    .expect(state.droppedCommands == 4 and state.preRestarts == 1 and state.postStops == 1)
    .expect(state.parentTold == 1 and state.watcherTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  run stateHandlerFailsTest = init
    .then(start(StateSourced, false))
    .then(failNext)
    .then(keep)
    .then(keep)
    .then(answer)
    .then(keep)
    .then(stop)
    .expect(state.droppedCommands == 3 and state.preRestarts == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171
  // fraktor-added: the write goes at the end of the actor, with the commands behind it.
  run stateStopsInWriteTest = init
    .then(start(StateSourced, false))
    .then(beginWrite(false))
    .then(keep)
    .then(keep)
    .then(stop)
    .expect(state.droppedWrites == 1 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  // fraktor-added: the write fails, and goes at the restart.
  run stateRestartsInWriteTest = init
    .then(start(StateSourced, false))
    .then(beginWrite(false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 1 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  run stateStopsInBackoffTest = init
    .then(start(StateSourced, true))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedCommands == 2 and state.postStops == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // fraktor-added: the write goes at once, and the commands behind it wait.
  run stateWriteFailsIntoBackoffTest = init
    .then(start(StateSourced, true))
    .then(beginWrite(false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 1 and state.droppedCommands == 2 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes wait for the write when the parent stops the actor.
  run eventStopsWithUnstashesTest = init
    .then(start(EventSourced, false))
    .then(beginWrite(false))
    .then(ask(true))
    .then(keep)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedWrites == 3 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes are used up before the write, and two wait when it fails.
  run eventRestartsWithUnstashesTest = init
    .then(start(EventSourced, false))
    .then(beginWrite(true))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  // fraktor-added: the unstashes go with the incarnation that failed, and the command waits.
  run eventBacksOffWithUnstashesTest = init
    .then(start(EventSourced, true))
    .then(beginWrite(false))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedCommands == 1 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-215
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:224-231
  // fraktor-added: the unstashes of an unhandled signal go, and the actor goes on.
  run eventLeavesUnstashesUnhandledTest = init
    .then(start(EventSourced, false))
    .then(beginWrite(false))
    .then(ask(false))
    .then(ask(true))
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 0 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: an actor that stops itself reports the oldest message, and drops both unstashes.
  run eventQuitsWithUnstashesTest = init
    .then(start(EventSourced, false))
    .then(quit(false))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: both unstashes have lost their messages before the actor stops itself.
  run eventQuitsWithClearedStashTest = init
    .then(start(EventSourced, false))
    .then(quit(true))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes wait for the write when the parent stops the actor.
  run stateStopsWithUnstashesTest = init
    .then(start(StateSourced, false))
    .then(beginWrite(false))
    .then(ask(true))
    .then(keep)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedWrites == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes are used up before the write, and two wait when it fails.
  run stateRestartsWithUnstashesTest = init
    .then(start(StateSourced, false))
    .then(beginWrite(true))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  // fraktor-added: the unstashes go with the incarnation that failed, and the command waits.
  run stateBacksOffWithUnstashesTest = init
    .then(start(StateSourced, true))
    .then(beginWrite(false))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedCommands == 1 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-215
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:224-231
  // fraktor-added: the unstashes of an unhandled signal go, and the actor goes on.
  run stateLeavesUnstashesUnhandledTest = init
    .then(start(StateSourced, false))
    .then(beginWrite(false))
    .then(ask(false))
    .then(ask(true))
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 0 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: an actor that stops itself reports the oldest message, and drops both unstashes.
  run stateQuitsWithUnstashesTest = init
    .then(start(StateSourced, false))
    .then(quit(false))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: both unstashes have lost their messages before the actor stops itself.
  run stateQuitsWithClearedStashTest = init
    .then(start(StateSourced, false))
    .then(quit(true))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)
}
