// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a persistent actor and the drops of the values that it keeps: the commands in its
// internal stash, the events and the callback of an open write, the states before and after that write
// (#3933), and the unstashes that its aggregate has asked for (#3906). They go at the end of an
// incarnation. An old state goes as soon as a write or a recovery replaces it, and a state for which
// there is no write goes at once (#3997). A recovery drops each event that it replays (#4016).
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
// drop had failed. An actor whose write is confirmed goes on in the same way: Pekko only replaces a
// reference to the state, and then runs the side effects and the waiting commands, or saves a snapshot. A
// reader of the state gets its answer, also when it is the last owner of the old one.
//
// A recovery gets one or more events from the event adapter for each event of the journal, and hands them to
// the event handler one after the other. Pekko forgets an event as soon as the handler returns. So the drop of
// a replayed event fails no recovery, and when the handler fails, that is the failure that everybody hears of.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:810-839, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:976-980, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:163-197, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-199, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:266-291, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-332, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:155-205, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:105-106, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-215, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:548, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:900-905, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/BehaviorSetup.scala:83-88, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:264-266, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:288-296, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/BehaviorSetup.scala:60-64
// spec: persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-478
// Differences: a value may fail as it is dropped, which the garbage collector never does. The unstash of
// Pekko's user stash has no function of the user. The effector takes one from the typed `StashBuffer`.
module persistent_leftover_drop_rules {
  // fraktor-added: the two kinds of persistent actors, which share the stash.
  type Kind = EventSourced | StateSourced

  // fraktor-added: what the actor shows outside, and what the history of the walk asks of it. `sent` counts the
  // commands that own a value, and `failures` the failures that ended an incarnation. `leftAlone` is how
  // many commands waited when the last backoff began. With `isStored` something was in the store before the
  // actor started, and `hasLoaded` tells that the actor got it. That is a state, or an event from which the
  // event adapter makes `storedEvents` events. With `refusesEvents` the event handler fails for the first of
  // them. `replayedEvents` counts the events that the adapter has made, and `handlerErrors` the errors that
  // name the failure of the event handler. `isConfirmed` tells that the store has
  // confirmed the write, and `isSettled` that nothing is left of it, neither a write nor a snapshot.
  // `unwrittenTallies` counts the states for which there was no write, or no actor at all when it has
  // `failedToStart`. `asked` counts the unstashes that the aggregate has asked for, and `pending` those that
  // the actor still holds. `reads` counts the reads of the state during which the store confirmed the write.
  type Contract = {
    kind: Kind,
    isStored: bool,
    storedEvents: int,
    refusesEvents: bool,
    hasLoaded: bool,
    failedToStart: bool,
    isWriting: bool,
    hasWritten: bool,
    takesSnapshot: bool,
    isConfirmed: bool,
    isSettled: bool,
    isBackingOff: bool,
    hasEnded: bool,
    endedInBackoff: bool,
    sent: int,
    waiting: int,
    leftAlone: int,
    failures: int,
    continued: int,
    handled: int,
    asksSnapshot: bool,
    reads: int,
    answeredReads: int,
    droppedCommands: int,
    droppedWrites: int,
    droppedTallies: int,
    unwrittenTallies: int,
    asked: int,
    pending: int,
    droppedUnstashes: int,
    replayedEvents: int,
    droppedEvents: int,
    handlerErrors: int,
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:900-905
  // fraktor-added: the actor waits for its write, or for the snapshot after it.
  pure def isOpen(c: Contract): bool = c.isWriting or (c.asksSnapshot and not(c.hasEnded))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:834-839
  // fraktor-added: all values of a write go with it, and none before. A snapshot after the write keeps them.
  pure def everyWriteGoesWhole(c: Contract): bool =
    c.droppedWrites == (if (c.hasWritten and not(isOpen(c))) valuesOfWrite(c.kind) else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:815
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:163-197
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:155-205
  // fraktor-added: a write that ends without its confirmation takes both states along. A confirmed write, or a
  // stored state, takes the one that it replaces, and the end of the actor takes the other. A state without a
  // write goes at once. Replayed events replace no state that owns a value, and the end takes the one they made.
  pure def bothStatesGo(c: Contract): bool =
    c.droppedTallies - c.unwrittenTallies == (if (c.storedEvents > 0) (if (c.hasLoaded and c.hasEnded) 1 else 0)
      else if (c.isStored) (if (c.hasLoaded) 1 else 0) + (if (c.hasEnded) 1 else 0)
      else if (c.isConfirmed) (if (c.hasEnded) STATES_OF_WRITE else 1)
      else if (c.hasWritten and not(c.isWriting)) STATES_OF_WRITE
      else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:830-833
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:976-980
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-332
  // fraktor-added: the callback of a write runs once when nothing is left of the write, and never before.
  pure def callbackRunsOnce(c: Contract): bool = c.continued == (if (c.isSettled) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:834-839
  // fraktor-added: the snapshot store gets the state of a confirmed write, and may keep the call open.
  pure def snapshotIsAsked(c: Contract): bool =
    c.asksSnapshot == (c.isConfirmed and c.takesSnapshot and not(c.isSettled))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // fraktor-added: every command that waited gets to its handler once nothing is left to wait for.
  pure def waitingCommandsFollow(c: Contract): bool =
    c.handled == (if (c.isSettled or c.hasLoaded) c.sent else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:815
  // fraktor-added: a reader goes on, although the old state goes with the end of its read.
  pure def everyReadIsAnswered(c: Contract): bool = c.answeredReads == c.reads

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: an unstash waits or was dropped once, and only an open write or its snapshot lets one wait.
  pure def everyUnstashGoesOnce(c: Contract): bool = and {
    c.asked == c.pending + c.droppedUnstashes,
    c.pending > 0 implies isOpen(c),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-199
  // fraktor-added: every event that the adapter has made goes once, whether the handler took it or not.
  pure def everyReplayedEventGoesOnce(c: Contract): bool = c.droppedEvents == c.replayedEvents

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:190-193
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:266-291
  // fraktor-added: a recovery that fails tells of the event handler, and of nothing else.
  pure def replayFailsByItsHandler(c: Contract): bool = c.handlerErrors == (if (c.refusesEvents) c.failures else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:145-146
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  pure def backoffKeepsCommands(c: Contract): bool = c.isBackingOff implies c.waiting == c.leftAlone

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:336-353
  pure def everyFailureIsSeen(c: Contract): bool = c.preRestarts == c.failures

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  // fraktor-added: a supervisor that waits for the restart keeps `PostStop` for the actor that follows, and
  // one that has failed to start has no signal handler yet.
  pure def postStopRunsOnce(c: Contract): bool =
    c.postStops == (if (c.hasEnded and not(c.endedInBackoff) and not(c.failedToStart)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  pure def endIsTold(c: Contract): bool = and {
    c.parentTold == (if (c.hasEnded) 1 else 0),
    c.watcherTold == (if (c.hasEnded) 1 else 0),
  }

  // fraktor-added: the panic of a drop reaches no log.
  pure def noPanicIsAnError(c: Contract): bool = c.errors == 0

  // fraktor-added: the end of one actor never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all sixteen rules together.
  pure def contractHolds(c: Contract): bool = and {
    everyCommandGoesOnce(c),
    everyWriteGoesWhole(c),
    bothStatesGo(c),
    callbackRunsOnce(c),
    snapshotIsAsked(c),
    waitingCommandsFollow(c),
    everyReadIsAnswered(c),
    everyUnstashGoesOnce(c),
    everyReplayedEventGoesOnce(c),
    replayFailsByItsHandler(c),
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

  // fraktor-added: bound of the events that the adapter makes from a stored one. The second panic ends the process.
  pure val MAX_EVENTS: int = 2

  // fraktor-added: bound of the unstashes in one walk.
  pure val MAX_ASKED: int = 4

  // fraktor-added: where the actor is. `Recovering` and `Writing` wait for the store, `Saving` for the snapshot
  // store, and `BackingOff` for the restart. `Running` waits for nothing.
  type Phase = Unstarted | Recovering | Writing | Saving | Running | BackingOff | Ended

  // fraktor-added: the input that a replay gives to the actor, to its parent or to its store.
  type Action = Init | Start({ kind: Kind, keepsCommands: bool, isStored: bool })
    | StartWithEvents({ events: int, isRefused: bool }) | Keep | FailNext | Load | Replay
    | FailStart({ kind: Kind }) | BeginWrite({ takesSnapshot: bool, usesUnstashes: bool, deletes: bool })
    | RefuseWrite | WriteAgain | Ask({ isHandled: bool }) | ConfirmWrite({ isRead: bool }) | SaveSnapshot | Quit({ clearsStash: bool }) | Answer
    | FailStore | Stop | Rest

  // fraktor-added: the actor and what the system has shown of it. With `keepsCommands` a failure of the store
  // leads to a backoff. With `deletes` the write of the walk removes the stored state. `failsNext` tells that the oldest command waits for its handler to fail. `continued`
  // counts the callbacks that ran, and `handled` the commands with a value that got to their handler.
  type State = {
    kind: Kind,
    keepsCommands: bool,
    isStored: bool,
    storedEvents: int,
    refusesEvents: bool,
    phase: Phase,
    failsNext: bool,
    failedToStart: bool,
    hasLoaded: bool,
    hasWritten: bool,
    takesSnapshot: bool,
    deletes: bool,
    isConfirmed: bool,
    isSettled: bool,
    endedInBackoff: bool,
    sent: int,
    waiting: int,
    leftAlone: int,
    failures: int,
    continued: int,
    handled: int,
    asksSnapshot: bool,
    reads: int,
    answeredReads: int,
    droppedCommands: int,
    droppedWrites: int,
    droppedTallies: int,
    unwrittenTallies: int,
    asked: int,
    pending: int,
    droppedUnstashes: int,
    replayedEvents: int,
    droppedEvents: int,
    handlerErrors: int,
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
    isStored: false,
    storedEvents: 0,
    refusesEvents: false,
    phase: Unstarted,
    failsNext: false,
    failedToStart: false,
    hasLoaded: false,
    hasWritten: false,
    takesSnapshot: false,
    deletes: false,
    isConfirmed: false,
    isSettled: false,
    endedInBackoff: false,
    sent: 0,
    waiting: 0,
    leftAlone: 0,
    failures: 0,
    continued: 0,
    handled: 0,
    asksSnapshot: false,
    reads: 0,
    answeredReads: 0,
    droppedCommands: 0,
    droppedWrites: 0,
    droppedTallies: 0,
    unwrittenTallies: 0,
    asked: 0,
    pending: 0,
    droppedUnstashes: 0,
    replayedEvents: 0,
    droppedEvents: 0,
    handlerErrors: 0,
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
    isStored: s.isStored,
    storedEvents: s.storedEvents,
    refusesEvents: s.refusesEvents,
    hasLoaded: s.hasLoaded,
    failedToStart: s.failedToStart,
    isWriting: s.phase == Writing,
    hasWritten: s.hasWritten,
    takesSnapshot: s.takesSnapshot,
    isConfirmed: s.isConfirmed,
    isSettled: s.isSettled,
    isBackingOff: s.phase == BackingOff,
    hasEnded: s.phase == Ended,
    endedInBackoff: s.endedInBackoff,
    sent: s.sent,
    waiting: s.waiting,
    leftAlone: s.leftAlone,
    failures: s.failures,
    continued: s.continued,
    handled: s.handled,
    asksSnapshot: s.asksSnapshot,
    reads: s.reads,
    answeredReads: s.answeredReads,
    droppedCommands: s.droppedCommands,
    droppedWrites: s.droppedWrites,
    droppedTallies: s.droppedTallies,
    unwrittenTallies: s.unwrittenTallies,
    asked: s.asked,
    pending: s.pending,
    droppedUnstashes: s.droppedUnstashes,
    replayedEvents: s.replayedEvents,
    droppedEvents: s.droppedEvents,
    handlerErrors: s.handlerErrors,
    preRestarts: s.preRestarts,
    postStops: s.postStops,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    errors: s.errors,
    othersRun: s.othersRun,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:900-905
  // fraktor-added: the states that own a value. An open write has the one before it and the one after it. A
  // stored state takes the place of one, too, and a stored event does not.
  pure def statesOf(s: State): int = match s.phase {
    | Writing => STATES_OF_WRITE
    | Saving => 1
    | Running => 1
    | Recovering => if (s.isStored and s.storedEvents == 0) 1 else 0
    | _ => 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740
  // fraktor-added: the events and the callback of a write go.
  pure def valuesDropped(s: State): State = { ...s, droppedWrites: s.droppedWrites + valuesOfWrite(s.kind) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740
  // fraktor-added: an incarnation that ends drops its states, and what its write holds.
  pure def writeDropped(s: State): State = {
    val gone = if (s.phase.in(Set(Writing, Saving))) valuesDropped(s) else s
    { ...gone, droppedTallies: s.droppedTallies + statesOf(s) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:815
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:329
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:163-197
  // fraktor-added: the new state takes the place of the old one, whose drop panics.
  pure def stateReplaced(s: State): State = { ...s, asksStore: false, droppedTallies: s.droppedTallies + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-199
  // fraktor-added: the adapter makes its events, and each of them goes, which panics.
  pure def eventsReplayed(s: State): State =
    { ...s, replayedEvents: s.replayedEvents + s.storedEvents, droppedEvents: s.droppedEvents + s.storedEvents }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: an incarnation that ends drops the unstashes that it still holds. A write
  // that ends lets them hand out their messages, and they go as well.
  pure def unstashesDropped(s: State): State = { ...s, pending: 0, droppedUnstashes: s.droppedUnstashes + s.pending }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // fraktor-added: the aggregate asks for unstashes that go at once. Either their messages have gone, or nobody
  // will hand out the rest.
  pure def usedUp(s: State): State =
    { ...s, asked: s.asked + UNSTASHES_OF_ASK, droppedUnstashes: s.droppedUnstashes + UNSTASHES_OF_ASK }

  // fraktor-added: a state for which there is no write goes at once, and its drop panics.
  pure def stateRefused(s: State): State =
    { ...s, droppedTallies: s.droppedTallies + 1, unwrittenTallies: s.unwrittenTallies + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // fraktor-added: the handlers get the waiting commands, and drop them.
  pure def drained(s: State): State =
    { ...s, phase: Running, handled: s.handled + s.waiting, droppedCommands: s.droppedCommands + s.waiting, waiting: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:830-833
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:976-980
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-332
  // fraktor-added: the callback runs and lets go of the values of the write, and the unstashes and the waiting
  // commands follow.
  pure def wentOn(s: State): State = drained({ ...unstashesDropped(valuesDropped(s)), continued: s.continued + 1, isSettled: true })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171
  pure def stashDropped(s: State): State = { ...s, waiting: 0, failsNext: false, droppedCommands: s.droppedCommands + s.waiting }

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
  action start(kind: Kind, keepsCommands: bool, isStored: bool): bool = all {
    state.phase == Unstarted,
    not(keepsCommands and isStored),
    take(Start({ kind: kind, keepsCommands: keepsCommands, isStored: isStored }), {
      ...state,
      kind: kind,
      keepsCommands: keepsCommands,
      isStored: isStored,
      phase: Recovering,
      asksStore: true,
    }),
  }

  // fraktor-added: an actor of any kind starts.
  action startAny: bool = {
    nondet kind = Set(EventSourced, StateSourced).oneOf()
    nondet keepsCommands = Bool.oneOf()
    nondet isStored = Bool.oneOf()
    start(kind, keepsCommands, isStored)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-199
  // fraktor-added: an event-sourced actor starts, and an event is in its journal. The adapter makes `events` events
  // of it. With `isRefused` the event handler fails for the first one.
  action startWithEvents(events: int, isRefused: bool): bool = all {
    state.phase == Unstarted,
    take(StartWithEvents({ events: events, isRefused: isRefused }), {
      ...state,
      isStored: true,
      storedEvents: events,
      refusesEvents: isRefused,
      phase: Recovering,
      asksStore: true,
    }),
  }

  // fraktor-added: one event or more, and an event handler that takes them or fails.
  action startWithAnyEvents: bool = {
    nondet events = 1.to(MAX_EVENTS).oneOf()
    nondet isRefused = Bool.oneOf()
    startWithEvents(events, isRefused)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/BehaviorSetup.scala:83-88
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/BehaviorSetup.scala:60-64
  // fraktor-added: the store of the aggregate does not exist. The initial state goes, and the actor ends with the
  // failure to find its store.
  action failStart(kind: Kind): bool = all {
    state.phase == Unstarted,
    take(
      FailStart({ kind: kind }),
      { ...stateRefused(state), kind: kind, phase: Ended, failedToStart: true, parentTold: 1, watcherTold: 1 },
    ),
  }

  // fraktor-added: an actor of any kind fails to start.
  action failAnyStart: bool = {
    nondet kind = Set(EventSourced, StateSourced).oneOf()
    failStart(kind)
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
    not(state.isStored),
    state.waiting == 0,
    not(state.failsNext),
    take(FailNext, { ...state, failsNext: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:163-197
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:155-205
  // fraktor-added: the stored state takes the place of the initial one, and the actor handles its commands.
  action load: bool = all {
    state.phase == Recovering,
    state.isStored,
    state.storedEvents == 0,
    take(Load, drained({ ...stateReplaced(state), hasLoaded: true })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-199
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:266-291
  // fraktor-added: the journal gives its event, and every event that the adapter makes of it panics as it goes. The
  // recovery ends, and the actor handles its commands. When the event handler fails, the actor restarts for that
  // reason, and asks the journal again.
  action replay: bool = all {
    state.phase == Recovering,
    state.storedEvents > 0,
    state.failures < MAX_FAILURES,
    val gone = eventsReplayed(state)
    take(Replay, if (state.refusesEvents) { ...restarted(gone), handlerErrors: state.handlerErrors + 1 } else drained({ ...gone, asksStore: false, hasLoaded: true })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:731-740
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateStoreInteractions.scala:69-90
  // fraktor-added: the actor recovers and starts a write. The driver lets no state panic before the write is open.
  // Only an event-sourced actor takes a snapshot. An aggregate that `usesUnstashes` handles the messages of two
  // of them before the write. Their panics leave the actor alone. Only a state-sourced actor deletes its state, and
  // a new initial one waits for the store meanwhile.
  action beginWrite(takesSnapshot: bool, usesUnstashes: bool, deletes: bool): bool = all {
    state.phase == Recovering,
    not(state.isStored),
    state.waiting == 0,
    not(state.failsNext),
    state.failures == 0,
    takesSnapshot implies state.kind == EventSourced,
    deletes implies state.kind == StateSourced,
    take(
      BeginWrite({ takesSnapshot: takesSnapshot, usesUnstashes: usesUnstashes, deletes: deletes }),
      {
        ...(if (usesUnstashes) usedUp(state) else state),
        phase: Writing,
        hasWritten: true,
        takesSnapshot: takesSnapshot,
        deletes: deletes,
      },
    ),
  }

  // fraktor-added: a write or a deletion, with or without a snapshot after it, and with or without unstashes before it.
  action beginAnyWrite: bool = {
    nondet takesSnapshot = Bool.oneOf()
    nondet usesUnstashes = Bool.oneOf()
    nondet deletes = Bool.oneOf()
    beginWrite(takesSnapshot, usesUnstashes, deletes)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:548
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:264-266
  // fraktor-added: the actor recovers, and code of the user fails after it has made the state for a write. That state
  // goes while the first panic unwinds. The failure is none of the store, so there is no backoff.
  action refuseWrite: bool = all {
    state.phase == Recovering,
    not(state.isStored),
    state.waiting == 0,
    not(state.failsNext),
    state.failures == 0,
    take(RefuseWrite, restarted(stateRefused(state))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:288-296
  // fraktor-added: the signal handler of a state-sourced aggregate asks for another write during the open one. It gets a
  // refusal, and the state that it gave goes. An event-sourced one makes no state then.
  action writeAgain: bool = all {
    state.phase == Writing,
    state.kind == StateSourced,
    state.unwrittenTallies == 0,
    take(WriteAgain, stateRefused(state)),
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

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:810-839
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-332
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:339-350
  // fraktor-added: the store confirms the last event. The state before the write goes and panics, and the actor
  // still runs its callback and the waiting commands, or asks for the snapshot. When somebody reads the state
  // meanwhile, as only an event-sourced actor allows, the old state goes with the end of the read.
  action confirmWrite(isRead: bool): bool = all {
    state.phase == Writing,
    isRead implies state.kind == EventSourced,
    val reads = if (isRead) 1 else 0
    val confirmed = { ...stateReplaced(state), isConfirmed: true, reads: reads, answeredReads: reads }
    take(ConfirmWrite({ isRead: isRead }), if (state.takesSnapshot) { ...confirmed, phase: Saving, asksSnapshot: true } else wentOn(confirmed)),
  }

  // fraktor-added: with or without a reader.
  action confirmAnyWrite: bool = {
    nondet isRead = Bool.oneOf()
    confirmWrite(isRead)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:976-980
  // fraktor-added: the snapshot is saved, and the actor does what has waited for it.
  action saveSnapshot: bool = all {
    state.phase == Saving,
    take(SaveSnapshot, wentOn({ ...state, asksSnapshot: false })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:77-105
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the actor recovers, and a command asks for unstashes and stops the actor. The oldest message
  // of the stash goes to the dead letters, unless the command clears the stash before.
  action quit(clearsStash: bool): bool = all {
    state.phase == Recovering,
    not(state.isStored),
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
    not(state.isStored),
    state.failures < MAX_FAILURES,
    take(FailStore, if (state.keepsCommands) backingOff(state) else restarted(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: the parent stops the actor.
  action stop: bool = all {
    state.phase.in(Set(Recovering, Writing, Saving, Running, BackingOff)),
    take(Stop, stopped(state)),
  }

  // fraktor-added: stutters once the actor has ended.
  action rest: bool = all { state.phase == Ended, take(Rest, state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startAny,
    startWithAnyEvents,
    failAnyStart,
    keep,
    failNext,
    load,
    replay,
    beginAnyWrite,
    refuseWrite,
    writeAgain,
    askAny,
    confirmAnyWrite,
    saveSnapshot,
    quitAny,
    answer,
    failStore,
    stop,
    rest,
  }

  // fraktor-added: `everyCommandGoesOnce` of the contract in the current state.
  val everyCommandGoesOnceNow: bool = everyCommandGoesOnce(view(state))

  // fraktor-added: `everyWriteGoesWhole` of the contract in the current state.
  val everyWriteGoesWholeNow: bool = everyWriteGoesWhole(view(state))

  // fraktor-added: `bothStatesGo` of the contract in the current state.
  val bothStatesGoNow: bool = bothStatesGo(view(state))

  // fraktor-added: `callbackRunsOnce` of the contract in the current state.
  val callbackRunsOnceNow: bool = callbackRunsOnce(view(state))

  // fraktor-added: `snapshotIsAsked` of the contract in the current state.
  val snapshotIsAskedNow: bool = snapshotIsAsked(view(state))

  // fraktor-added: `waitingCommandsFollow` of the contract in the current state.
  val waitingCommandsFollowNow: bool = waitingCommandsFollow(view(state))

  // fraktor-added: `everyReadIsAnswered` of the contract in the current state.
  val everyReadIsAnsweredNow: bool = everyReadIsAnswered(view(state))

  // fraktor-added: `everyUnstashGoesOnce` of the contract in the current state.
  val everyUnstashGoesOnceNow: bool = everyUnstashGoesOnce(view(state))

  // fraktor-added: `everyReplayedEventGoesOnce` of the contract in the current state.
  val everyReplayedEventGoesOnceNow: bool = everyReplayedEventGoesOnce(view(state))

  // fraktor-added: `replayFailsByItsHandler` of the contract in the current state.
  val replayFailsByItsHandlerNow: bool = replayFailsByItsHandler(view(state))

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
    state.phase == Running implies state.waiting == 0 and not(state.asksStore),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242
  // fraktor-added: two commands wait at a restart, and two at the stop.
  run eventRestartsAndStopsTest = init
    .then(start(EventSourced, false, false))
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
    .then(start(EventSourced, false, false))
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
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(stop)
    .expect(state.droppedWrites == 3 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  // fraktor-added: the write fails, and goes at the restart.
  run eventRestartsInWriteTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 3 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  run eventStopsInBackoffTest = init
    .then(start(EventSourced, true, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedCommands == 2 and state.postStops == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // fraktor-added: the write goes at once, and the commands behind it wait.
  run eventWriteFailsIntoBackoffTest = init
    .then(start(EventSourced, true, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 3 and state.droppedCommands == 2 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171
  // fraktor-added: two commands wait at a restart, and two at the stop.
  run stateRestartsAndStopsTest = init
    .then(start(StateSourced, false, false))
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
    .then(start(StateSourced, false, false))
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
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(stop)
    .expect(state.droppedWrites == 1 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:432-460
  // fraktor-added: the write fails, and goes at the restart.
  run stateRestartsInWriteTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 1 and state.droppedTallies == 2 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  run stateStopsInBackoffTest = init
    .then(start(StateSourced, true, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedCommands == 2 and state.postStops == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/scaladsl/EventSourcedBehaviorStashSpec.scala:462-478
  // fraktor-added: the write goes at once, and the commands behind it wait.
  run stateWriteFailsIntoBackoffTest = init
    .then(start(StateSourced, true, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedWrites == 1 and state.droppedCommands == 2 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:830-833
  // fraktor-added: the old state goes, and the callback and both waiting commands follow.
  run eventGoesOnAfterWriteTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(confirmWrite(false))
    .expect(state.droppedTallies == 1 and state.continued == 1 and state.handled == 2 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.droppedWrites == 3 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:834-839
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:976-980
  // fraktor-added: the callback and the waiting command follow the snapshot.
  run eventSavesSnapshotAfterWriteTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(true, false, false))
    .then(keep)
    .then(confirmWrite(false))
    .expect(state.droppedTallies == 1 and state.asksSnapshot and state.continued == 0 and state.handled == 0 and invariant)
    .then(saveSnapshot)
    .expect(state.continued == 1 and state.handled == 1 and state.droppedWrites == 3 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/EventSourcedBehaviorImpl.scala:237-242
  // fraktor-added: the actor stops while the snapshot store works, with what the write has left.
  run eventStopsInSnapshotTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(true, false, false))
    .then(ask(true))
    .then(keep)
    .then(keep)
    .then(confirmWrite(false))
    .then(stop)
    .expect(state.continued == 0 and state.handled == 0 and state.droppedCommands == 2)
    .expect(state.droppedWrites == 3 and state.droppedTallies == 2 and state.droppedUnstashes == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingSnapshot.scala:163-197
  // fraktor-added: the snapshot takes the place of the initial state, and the waiting commands follow.
  run eventLoadsSnapshotTest = init
    .then(start(EventSourced, false, true))
    .then(keep)
    .then(keep)
    .then(load)
    .expect(state.droppedTallies == 1 and state.handled == 2 and state.preRestarts == 0 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:321-332
  // fraktor-added: the old state goes, and the callback and both waiting commands follow.
  run stateGoesOnAfterWriteTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(keep)
    .then(confirmWrite(false))
    .expect(state.droppedTallies == 1 and state.continued == 1 and state.handled == 2 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.droppedWrites == 1 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:339-350
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateStoreInteractions.scala:69-90
  // fraktor-added: the store confirms that it has deleted the state. A new initial state takes the place of the old
  // one, whose drop panics, and the callback and the waiting commands follow.
  run stateGoesOnAfterDeleteTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, true))
    .then(keep)
    .then(keep)
    .then(confirmWrite(false))
    .expect(state.droppedTallies == 1 and state.continued == 1 and state.handled == 2 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.droppedWrites == 1 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Recovering.scala:155-205
  // fraktor-added: the stored state takes the place of the initial one, and the waiting commands follow.
  run stateLoadsStoredStateTest = init
    .then(start(StateSourced, false, true))
    .then(keep)
    .then(keep)
    .then(load)
    .expect(state.droppedTallies == 1 and state.handled == 2 and state.preRestarts == 0 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/DurableStateBehaviorImpl.scala:165-171
  // fraktor-added: the actor stops before it gets the stored state.
  run stateStopsBeforeLoadTest = init
    .then(start(StateSourced, false, true))
    .then(keep)
    .then(keep)
    .then(stop)
    .expect(state.droppedTallies == 1 and state.handled == 0 and state.droppedCommands == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes wait for the write when the parent stops the actor.
  run eventStopsWithUnstashesTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(ask(true))
    .then(keep)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedWrites == 3 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes are used up before the write, and two wait when it fails.
  run eventRestartsWithUnstashesTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, true, false))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  // fraktor-added: the unstashes go with the incarnation that failed, and the command waits.
  run eventBacksOffWithUnstashesTest = init
    .then(start(EventSourced, true, false))
    .then(beginWrite(false, false, false))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedCommands == 1 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-215
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:224-231
  // fraktor-added: the unstashes of an unhandled signal go, and the actor goes on.
  run eventLeavesUnstashesUnhandledTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(ask(false))
    .then(ask(true))
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 0 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: an actor that stops itself reports the oldest message, and drops both unstashes.
  run eventQuitsWithUnstashesTest = init
    .then(start(EventSourced, false, false))
    .then(quit(false))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: both unstashes have lost their messages before the actor stops itself.
  run eventQuitsWithClearedStashTest = init
    .then(start(EventSourced, false, false))
    .then(quit(true))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes wait for the write when the parent stops the actor.
  run stateStopsWithUnstashesTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(ask(true))
    .then(keep)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedWrites == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: two unstashes are used up before the write, and two wait when it fails.
  run stateRestartsWithUnstashesTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, true, false))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:256-274
  // fraktor-added: the unstashes go with the incarnation that failed, and the command waits.
  run stateBacksOffWithUnstashesTest = init
    .then(start(StateSourced, true, false))
    .then(beginWrite(false, false, false))
    .then(ask(true))
    .then(keep)
    .then(failStore)
    .then(stop)
    .expect(state.droppedUnstashes == 2 and state.droppedCommands == 1 and state.postStops == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:202-215
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:224-231
  // fraktor-added: the unstashes of an unhandled signal go, and the actor goes on.
  run stateLeavesUnstashesUnhandledTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(ask(false))
    .then(ask(true))
    .then(stop)
    .expect(state.droppedUnstashes == 4 and state.preRestarts == 0 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: an actor that stops itself reports the oldest message, and drops both unstashes.
  run stateQuitsWithUnstashesTest = init
    .then(start(StateSourced, false, false))
    .then(quit(false))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  // fraktor-added: both unstashes have lost their messages before the actor stops itself.
  run stateQuitsWithClearedStashTest = init
    .then(start(StateSourced, false, false))
    .then(quit(true))
    .expect(state.droppedUnstashes == 2 and state.preRestarts == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: the unstashes hand out their messages once the write has gone.
  run eventGoesOnWithUnstashesTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(ask(true))
    .then(keep)
    .then(confirmWrite(false))
    .expect(state.pending == 0 and state.droppedUnstashes == 2 and state.handled == 1 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/StashManagement.scala:142-163
  // fraktor-added: the unstashes hand out their messages once the write has gone.
  run stateGoesOnWithUnstashesTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(ask(true))
    .then(keep)
    .then(confirmWrite(false))
    .expect(state.pending == 0 and state.droppedUnstashes == 2 and state.handled == 1 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:815
  // fraktor-added: the reader is the last owner of the old state, and gets its answer.
  run eventGoesOnDuringReadTest = init
    .then(start(EventSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(keep)
    .then(confirmWrite(true))
    .expect(state.answeredReads == 1 and state.continued == 1 and state.handled == 1 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 2 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala:548
  // fraktor-added: the state for the write goes while the failure of the user's code unwinds.
  run eventRestartsAfterRefusedWriteTest = init
    .then(start(EventSourced, false, false))
    .then(refuseWrite)
    .then(keep)
    .then(stop)
    .expect(state.droppedTallies == 1 and state.preRestarts == 1 and state.droppedCommands == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:264-266
  // fraktor-added: the same. A failure of the user's code leads to no backoff.
  run stateRestartsAfterRefusedWriteTest = init
    .then(start(StateSourced, true, false))
    .then(refuseWrite)
    .then(keep)
    .then(stop)
    .expect(state.droppedTallies == 1 and state.preRestarts == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/Running.scala:288-296
  // fraktor-added: the state of the second write goes, and the first write ends as usual.
  run stateRefusesSecondWriteTest = init
    .then(start(StateSourced, false, false))
    .then(beginWrite(false, false, false))
    .then(writeAgain)
    .then(keep)
    .then(confirmWrite(false))
    .expect(state.droppedTallies == 2 and state.continued == 1 and state.handled == 1 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 3 and state.preRestarts == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/BehaviorSetup.scala:83-88
  // fraktor-added: the initial state goes, and the failure of the start stays the one that is told.
  run eventFailsToStartTest = init
    .then(failStart(EventSourced))
    .expect(state.droppedTallies == 1 and state.errors == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/BehaviorSetup.scala:60-64
  // fraktor-added: the initial state goes, and the failure of the start stays the one that is told.
  run stateFailsToStartTest = init
    .then(failStart(StateSourced))
    .expect(state.droppedTallies == 1 and state.errors == 0 and state.parentTold == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:138-199
  // fraktor-added: the replayed event goes, the recovery ends, and the waiting commands follow.
  run eventReplaysOneEventTest = init
    .then(startWithEvents(1, false))
    .then(keep)
    .then(keep)
    .then(replay)
    .expect(state.droppedEvents == 1 and state.handled == 2 and state.preRestarts == 0 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:186-188
  // fraktor-added: the adapter makes two events of the stored one. Each goes after its turn.
  run eventReplaysTwoEventsTest = init
    .then(startWithEvents(2, false))
    .then(keep)
    .then(keep)
    .then(replay)
    .expect(state.droppedEvents == 2 and state.handled == 2 and state.preRestarts == 0 and invariant)
    .then(stop)
    .expect(state.droppedTallies == 1 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:190-193
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:266-291
  // fraktor-added: the event handler fails, and the event goes as the actor fails with that cause.
  run eventRefusesReplayedEventTest = init
    .then(startWithEvents(1, true))
    .then(keep)
    .then(keep)
    .then(replay)
    .expect(state.droppedEvents == 1 and state.handlerErrors == 1 and state.preRestarts == 1 and invariant)
    .then(stop)
    .expect(state.droppedCommands == 2 and state.handled == 0 and state.postStops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:190-193
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/ReplayingEvents.scala:266-291
  // fraktor-added: the event handler fails for the first of two events at each recovery. The second event goes
  // without its turn.
  run eventRefusesTwoReplayedEventsTest = init
    .then(startWithEvents(2, true))
    .then(keep)
    .then(replay)
    .then(replay)
    .expect(state.droppedEvents == 4 and state.handlerErrors == 2 and state.preRestarts == 2 and invariant)
    .then(stop)
    .expect(state.handled == 0 and state.parentTold == 1 and state.postStops == 1 and invariant)
}
