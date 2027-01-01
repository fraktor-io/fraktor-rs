// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a failure that the kernel reports and the log handler that panics at that
// report (#3991).
//
// Pekko reports what a send throws in the `catch` of the cell of the receiver, and that report has
// a `finally` and no `catch`. So what the handler throws goes on to whoever sends. A sender outside
// gets it. An actor that sends in its `receive`, or while it handles a system message, fails with
// it. An actor whose own failure cannot be told to its parent stops in an emergency. A send of the
// scheduler and the uncaught exception handler have nobody above them, so what the handler throws
// there reaches no actor.
//
// A new actor keeps what it is sent until its parent has started it. The parent starts it first, and
// then sends the kept messages on, each with a run of its own. So an executor that refuses the start
// fails the parent before any of them is sent. What the handler throws at the report of one of them
// fails the parent as well, and what was kept behind that message is lost.
//
// The publication of an event is a send to each subscriber. A typed subscriber gets the event in a
// form of its own. The send of that form fails as any other, and is reported once.
//
// The run of an actor that has stopped sends the system messages that it still has to the dead
// letters. A send for them may fail as well. What the handler throws there ends in the run.
//
// A dispatcher reports a task that throws in the same way. What the handler throws there goes to
// whoever runs the task, here the caller that hands it over.
//
// The thrown value is a value of the user, and its `Drop` may panic. That panic never reaches
// anybody, also not while the panic of the handler unwinds, where it would end the process. A
// platform may keep nothing of what it has caught. The failure counts all the same.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-179, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:91-102, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:541-544, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:579-581, actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-116, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-276, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-133, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250, actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:327-345, actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
// spec: no counterpart.
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module failure_report_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-179
  type Source =
    | OutsideSend
    | RefusedSend
    | FailedCheck
    | FailedTask
    | TypedEvent
    | ActorSend
    | OwnNotice
    | FailedNotice
    | TimedSend
    | UnkeptNotice
    | HeldSend
    | RefusedStart
    | RefusedHandOn
    | LeftMessage
    | UncaughtError

  // fraktor-added: what the log handler does at the report.
  type Handler = Returns | Panics

  // fraktor-added: what the drop of the thrown value does.
  type Thrown = Quiet | PanicsInDrop

  // fraktor-added: what comes back to a sender outside the system.
  type Raised = NoPanic | ByHandler | ByFailure

  // fraktor-added: what the guardian fails with, which is the parent of the actor.
  type Guardian = Unharmed | FailsByRefusal | FailsByHandler

  // fraktor-added: what becomes of the actor or the system that the failure met.
  type Fate =
    | GoesOn
    | Restarts
    | Suspended
    | StopsInEmergency
    | Stopped
    | NeverStarts
    | EndsWithSystem

  // fraktor-added: what a failure and its report show outside.
  type Contract = {
    source: Source,
    handler: Handler,
    hasFailed: bool,
    isFollowed: bool,
    reports: int,
    raised: Raised,
    dropped: int,
    starts: int,
    stops: int,
    emergencies: int,
    guardian: Guardian,
    heldHandled: int,
    nextHandled: int,
    othersHandled: int,
  }

  // fraktor-added: whether a caller outside the system stands above the report.
  pure def isFromOutside(source: Source): bool =
    Set(OutsideSend, RefusedSend, FailedCheck, FailedTask, TypedEvent).contains(source)

  // fraktor-added: a failed check carries an error of the library, and no value of the user.
  pure def carriesValue(source: Source): bool = source != FailedCheck

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:541-544
  pure def failsTheActor(source: Source): bool = Set(ActorSend, OwnNotice, UnkeptNotice).contains(source)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-133
  pure def failsBehindStart(source: Source): bool = Set(HeldSend, RefusedHandOn).contains(source)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-133
  pure def waitsForStart(source: Source): bool = failsBehindStart(source) or source == RefusedStart

  // fraktor-added: how many messages wait for the start that an executor then refuses a run for.
  pure val KEPT: int = 2

  // fraktor-added: what the report means for the actor, by who stands above it.
  pure def fateOf(source: Source, handler: Handler): Fate =
    if (source == LeftMessage) Stopped
    else if (source == RefusedStart) NeverStarts
    else if (source == FailedNotice) (if (handler == Panics) StopsInEmergency else Suspended)
    else if (handler == Returns) GoesOn
    else if (failsTheActor(source)) Restarts
    else if (failsBehindStart(source)) EndsWithSystem
    else GoesOn

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:91-102
  pure def failureIsReportedOnce(c: Contract): bool =
    c.reports == (if (c.hasFailed and c.source != RefusedStart) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  pure def handlerPanicReachesSender(c: Contract): bool =
    (c.raised == ByHandler) == (c.hasFailed and c.handler == Panics and isFromOutside(c.source))

  // fraktor-added: the drop of the thrown value fails nobody.
  pure def dropStaysInside(c: Contract): bool = c.raised != ByFailure

  // fraktor-added: the thrown value goes with its report.
  pure def valueIsGone(c: Contract): bool =
    c.dropped == (if (c.hasFailed and carriesValue(c.source)) 1 else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:215-247
  pure def actorMeetsItsFate(c: Contract): bool =
    c.hasFailed implies match fateOf(c.source, c.handler) {
      | GoesOn => c.starts == 1 and c.stops == 0 and c.emergencies == 0
      | Restarts => c.starts == 2 and c.stops == 1 and c.emergencies == 0
      | Suspended => c.starts == 1 and c.stops == 0 and c.emergencies == 0
      | StopsInEmergency => c.starts == 1 and c.stops == 1 and c.emergencies == 1
      | Stopped => c.starts == 1 and c.stops == 1 and c.emergencies == 0
      | NeverStarts => c.starts == 0 and c.stops == 0 and c.emergencies == 0
      | EndsWithSystem => c.starts == 1 and c.stops == 1 and c.emergencies == 0
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  pure def guardianFailsWithFirst(c: Contract): bool = {
    val fate = fateOf(c.source, c.handler)
    c.guardian == (
      if (not(c.hasFailed)) Unharmed
      else if (fate == NeverStarts) FailsByRefusal
      else if (fate == EndsWithSystem) FailsByHandler
      else Unharmed
    )
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def nothingIsSentBehindPanic(c: Contract): bool =
    c.heldHandled == (
      if (c.hasFailed and c.source == RefusedHandOn and c.handler == Returns) KEPT else 0
    )

  // fraktor-added: whether the failure of the guardian has ended the system.
  pure def endsTheSystem(fate: Fate): bool = fate == EndsWithSystem or fate == NeverStarts

  // fraktor-added: an actor that goes on or restarts takes what comes next.
  pure def nextIsHandled(c: Contract): bool = {
    val fate = fateOf(c.source, c.handler)
    c.isFollowed implies c.nextHandled == (if (fate == GoesOn or fate == Restarts) 1 else 0)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  pure def othersGoOn(c: Contract): bool =
    c.isFollowed implies
      c.othersHandled == (if (endsTheSystem(fateOf(c.source, c.handler))) 0 else 1)

  // fraktor-added: all nine rules together.
  pure def contractHolds(c: Contract): bool = and {
    failureIsReportedOnce(c),
    handlerPanicReachesSender(c),
    dropStaysInside(c),
    valueIsGone(c),
    actorMeetsItsFate(c),
    guardianFailsWithFirst(c),
    nothingIsSentBehindPanic(c),
    nextIsHandled(c),
    othersGoOn(c),
  }
}

module failure_report_boundary {
  import failure_report_rules.*

  // fraktor-added: every place in which something fails.
  pure val SOURCES: Set[Source] = Set(
    OutsideSend,
    RefusedSend,
    FailedCheck,
    FailedTask,
    TypedEvent,
    ActorSend,
    OwnNotice,
    FailedNotice,
    TimedSend,
    UnkeptNotice,
    HeldSend,
    RefusedStart,
    RefusedHandOn,
    LeftMessage,
    UncaughtError,
  )

  // fraktor-added: how far one system is.
  type Progress = Unstarted | Running | Failed | Followed

  // fraktor-added: one system in which one thing fails, and what it has shown.
  type State = {
    progress: Progress,
    source: Source,
    handler: Handler,
    thrown: Thrown,
    reports: int,
    raised: Raised,
    dropped: int,
    starts: int,
    stops: int,
    emergencies: int,
    guardian: Guardian,
    heldHandled: int,
    nextHandled: int,
    othersHandled: int,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no system yet.
  pure val initial: State = {
    progress: Unstarted,
    source: OutsideSend,
    handler: Returns,
    thrown: Quiet,
    reports: 0,
    raised: NoPanic,
    dropped: 0,
    starts: 0,
    stops: 0,
    emergencies: 0,
    guardian: Unharmed,
    heldHandled: 0,
    nextHandled: 0,
    othersHandled: 0,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    source: s.source,
    handler: s.handler,
    hasFailed: s.progress == Failed or s.progress == Followed,
    isFollowed: s.progress == Followed,
    reports: s.reports,
    raised: s.raised,
    dropped: s.dropped,
    starts: s.starts,
    stops: s.stops,
    emergencies: s.emergencies,
    guardian: s.guardian,
    heldHandled: s.heldHandled,
    nextHandled: s.nextHandled,
    othersHandled: s.othersHandled,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:91-102
  pure def reported(s: State): State = { ...s, reports: s.reports + 1 }

  // fraktor-added: the thing has failed, and the value that it threw is gone.
  pure def thrownAway(s: State): State =
    { ...s, progress: Failed, dropped: if (carriesValue(s.source)) 1 else 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:541-544
  pure def restarted(s: State): State = { ...s, starts: s.starts + 1, stops: s.stops + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:235-245
  pure def stoppedInEmergency(s: State): State =
    { ...s, stops: s.stops + 1, emergencies: s.emergencies + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:112-133
  pure def heldActorStarted(s: State): State = { ...s, starts: s.starts + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  pure def startRefused(s: State): State = { ...s, guardian: FailsByRefusal }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  pure def keptSentOn(s: State): State =
    { ...s, heldHandled: if (s.handler == Returns) KEPT else s.heldHandled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:327-345
  pure def actorStopped(s: State): State = { ...s, stops: s.stops + 1 }

  // fraktor-added: the guardian fails, so the system ends and every actor of it stops.
  pure def systemEnded(s: State): State = { ...s, stops: s.stops + 1, guardian: FailsByHandler }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-179
  pure def handlerPanicked(s: State): State = match s.source {
    | ActorSend => restarted(s)
    | OwnNotice => restarted(s)
    | UnkeptNotice => restarted(s)
    | FailedNotice => stoppedInEmergency(s)
    | HeldSend => systemEnded(s)
    | RefusedHandOn => systemEnded(s)
    | TimedSend => s
    | LeftMessage => s
    | UncaughtError => s
    | _ => { ...s, raised: ByHandler }
  }

  // fraktor-added: what goes on in any case, whatever the handler does.
  pure def met(s: State): State = match s.source {
    | HeldSend => heldActorStarted(s)
    | RefusedHandOn => keptSentOn(heldActorStarted(s))
    | LeftMessage => actorStopped(s)
    | _ => s
  }

  // fraktor-added: the failure, its report, and what comes of the panic of the handler.
  pure def failed(s: State): State = {
    val thrown = thrownAway(s)
    if (s.source == RefusedStart) startRefused(thrown)
    else {
      val behind = met(reported(thrown))
      if (s.handler == Panics) handlerPanicked(behind) else behind
    }
  }

  // fraktor-added: whether the actor still takes a message behind the failure.
  pure def takesNext(s: State): bool = {
    val fate = fateOf(s.source, s.handler)
    fate == GoesOn or fate == Restarts
  }

  // fraktor-added: one more message for the actor, and one for another actor of the system.
  pure def followed(s: State): State = {
    ...s,
    progress: Followed,
    nextHandled: if (takesNext(s)) s.nextHandled + 1 else s.nextHandled,
    othersHandled: if (endsTheSystem(fateOf(s.source, s.handler))) 0 else 1,
  }

  // fraktor-added: the system runs, and is about to fail in this way.
  pure def isAbout(s: State, source: Source, handler: Handler, thrown: Thrown): bool = and {
    s.progress == Running,
    s.source == source,
    s.handler == handler,
    s.thrown == thrown,
  }

  // fraktor-added: no system yet.
  action init: bool = state' = initial

  // fraktor-added: starts a system. A guardian has not started an actor that is sent something before its start.
  action startWith(source: Source, handler: Handler, thrown: Thrown): bool = all {
    state.progress == Unstarted,
    state' = {
      ...initial,
      progress: Running,
      source: source,
      handler: handler,
      thrown: thrown,
      starts: if (waitsForStart(source)) 0 else 1,
    },
  }

  // fraktor-added: starts a system for any failure, any handler and any thrown value.
  action start: bool = {
    nondet source = SOURCES.oneOf()
    nondet handler = Set(Returns, Panics).oneOf()
    nondet thrown = Set(Quiet, PanicsInDrop).oneOf()
    startWith(source, handler, thrown)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-179
  action raiseFailure: bool = all {
    state.progress == Running,
    state' = failed(state),
  }

  // fraktor-added: sends the messages behind the failure.
  action goOn: bool = all {
    state.progress == Failed,
    state' = followed(state),
  }

  // fraktor-added: stutters behind the last message.
  action rest: bool = all {
    state.progress == Followed,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { start, raiseFailure, goOn, rest }

  // fraktor-added: negative control, the report keeps the panic of the handler (#3991).
  action mutantSwallowsHandlerPanic: bool = all {
    isAbout(state, OutsideSend, Panics, Quiet),
    state' = { ...failed(state), raised: NoPanic },
  }

  // fraktor-added: negative control, the drop of the thrown value reaches the sender.
  action mutantLeaksDropPanic: bool = all {
    isAbout(state, OutsideSend, Returns, PanicsInDrop),
    state' = { ...failed(state), raised: ByFailure },
  }

  // fraktor-added: negative control, the drop of the thrown value takes the place of the panic of the handler.
  action mutantDropReplacesHandlerPanic: bool = all {
    isAbout(state, OutsideSend, Panics, PanicsInDrop),
    state' = { ...failed(state), raised: ByFailure },
  }

  // fraktor-added: negative control, the drop of what a task threw reaches whoever runs the task.
  action mutantTaskLeaksDropPanic: bool = all {
    isAbout(state, FailedTask, Returns, PanicsInDrop),
    state' = { ...failed(state), raised: ByFailure },
  }

  // fraktor-added: negative control, the thrown value outlives its report.
  action mutantKeepsValue: bool = all {
    isAbout(state, UncaughtError, Returns, Quiet),
    state' = { ...failed(state), dropped: 0 },
  }

  // fraktor-added: negative control, the panic of the handler is reported as another failed send.
  action mutantReportsRefusalTwice: bool = all {
    isAbout(state, RefusedSend, Panics, Quiet),
    state' = { ...failed(state), reports: 2 },
  }

  // fraktor-added: negative control, the panic of the handler is reported behind a failed check as well.
  action mutantReportsCheckTwice: bool = all {
    isAbout(state, FailedCheck, Panics, Quiet),
    state' = { ...failed(state), reports: 2 },
  }

  // fraktor-added: negative control, the panic of the handler at an event for a typed actor is reported as another failure.
  action mutantReportsTypedEventTwice: bool = all {
    isAbout(state, TypedEvent, Panics, Quiet),
    state' = { ...failed(state), reports: 2 },
  }

  // fraktor-added: negative control, the actor that sends hears nothing of the panic of the handler.
  action mutantSparesSendingActor: bool = all {
    isAbout(state, ActorSend, Panics, Quiet),
    state' = { ...failed(state), starts: 1, stops: 0 },
  }

  // fraktor-added: negative control, the panic of the handler leaves the run of a system message and ends the system.
  action mutantNoticeEndsSystem: bool = all {
    isAbout(state, OwnNotice, Panics, Quiet),
    state' = { ...failed(state), starts: 1 },
  }

  // fraktor-added: negative control, an actor whose parent cannot be told stays suspended.
  action mutantSkipsEmergencyStop: bool = all {
    isAbout(state, FailedNotice, Panics, Quiet),
    state' = { ...failed(state), stops: 0, emergencies: 0 },
  }

  // fraktor-added: negative control, the panic of the handler leaves the send of a timer and ends the system.
  action mutantTimerEndsSystem: bool = all {
    isAbout(state, TimedSend, Panics, Quiet),
    state' = { ...failed(state), stops: 1 },
  }

  // fraktor-added: negative control, the panic of the handler keeps the new actor from its start.
  action mutantHeldActorNeverStarts: bool = all {
    isAbout(state, HeldSend, Panics, Quiet),
    state' = { ...failed(state), starts: 0, stops: 0 },
  }

  // fraktor-added: negative control, a kept message is sent before the executor refuses the start.
  action mutantSendsBeforeRefusal: bool = all {
    isAbout(state, RefusedStart, Panics, Quiet),
    state' = { ...failed(state), reports: 1, guardian: FailsByHandler },
  }

  // fraktor-added: negative control, the messages behind the panic of the handler are sent on all the same.
  action mutantSendsBehindPanic: bool = all {
    isAbout(state, RefusedHandOn, Panics, Quiet),
    state' = { ...failed(state), heldHandled: KEPT },
  }

  // fraktor-added: negative control, a failure without its value does not count.
  action mutantIgnoresUnkeptFailure: bool = all {
    isAbout(state, UnkeptNotice, Panics, Quiet),
    state' = { ...failed(state), starts: 1, stops: 0 },
  }

  // fraktor-added: negative control, the panic of the handler leaves the run of an actor that has stopped.
  action mutantLeavesRunOfStoppedActor: bool = all {
    isAbout(state, LeftMessage, Panics, Quiet),
    state' = { ...failed(state), raised: ByHandler },
  }

  // fraktor-added: negative control, the panic of the handler at an uncaught error reaches the sender.
  action mutantUncaughtReachesSender: bool = all {
    isAbout(state, UncaughtError, Panics, Quiet),
    state' = { ...failed(state), raised: ByHandler },
  }

  // fraktor-added: walks that take `mutantSwallowsHandlerPanic`.
  action mutantStepSwallowsHandlerPanic: bool = any {
    startWith(OutsideSend, Panics, Quiet),
    mutantSwallowsHandlerPanic,
    goOn,
  }

  // fraktor-added: walks that take `mutantLeaksDropPanic`.
  action mutantStepLeaksDropPanic: bool = any {
    startWith(OutsideSend, Returns, PanicsInDrop),
    mutantLeaksDropPanic,
    goOn,
  }

  // fraktor-added: walks that take `mutantDropReplacesHandlerPanic`.
  action mutantStepDropReplacesHandlerPanic: bool = any {
    startWith(OutsideSend, Panics, PanicsInDrop),
    mutantDropReplacesHandlerPanic,
    goOn,
  }

  // fraktor-added: walks that take `mutantTaskLeaksDropPanic`.
  action mutantStepTaskLeaksDropPanic: bool = any {
    startWith(FailedTask, Returns, PanicsInDrop),
    mutantTaskLeaksDropPanic,
    goOn,
  }

  // fraktor-added: walks that take `mutantKeepsValue`.
  action mutantStepKeepsValue: bool = any {
    startWith(UncaughtError, Returns, Quiet),
    mutantKeepsValue,
    goOn,
  }

  // fraktor-added: walks that take `mutantReportsRefusalTwice`.
  action mutantStepReportsRefusalTwice: bool = any {
    startWith(RefusedSend, Panics, Quiet),
    mutantReportsRefusalTwice,
    goOn,
  }

  // fraktor-added: walks that take `mutantReportsCheckTwice`.
  action mutantStepReportsCheckTwice: bool = any {
    startWith(FailedCheck, Panics, Quiet),
    mutantReportsCheckTwice,
    goOn,
  }

  // fraktor-added: walks that take `mutantReportsTypedEventTwice`.
  action mutantStepReportsTypedEventTwice: bool = any {
    startWith(TypedEvent, Panics, Quiet),
    mutantReportsTypedEventTwice,
    goOn,
  }

  // fraktor-added: walks that take `mutantSparesSendingActor`.
  action mutantStepSparesSendingActor: bool = any {
    startWith(ActorSend, Panics, Quiet),
    mutantSparesSendingActor,
    goOn,
  }

  // fraktor-added: walks that take `mutantNoticeEndsSystem`.
  action mutantStepNoticeEndsSystem: bool = any {
    startWith(OwnNotice, Panics, Quiet),
    mutantNoticeEndsSystem,
    goOn,
  }

  // fraktor-added: walks that take `mutantSkipsEmergencyStop`.
  action mutantStepSkipsEmergencyStop: bool = any {
    startWith(FailedNotice, Panics, Quiet),
    mutantSkipsEmergencyStop,
    goOn,
  }

  // fraktor-added: walks that take `mutantTimerEndsSystem`.
  action mutantStepTimerEndsSystem: bool = any {
    startWith(TimedSend, Panics, Quiet),
    mutantTimerEndsSystem,
    goOn,
  }

  // fraktor-added: walks that take `mutantHeldActorNeverStarts`.
  action mutantStepHeldActorNeverStarts: bool = any {
    startWith(HeldSend, Panics, Quiet),
    mutantHeldActorNeverStarts,
    goOn,
  }

  // fraktor-added: walks that take `mutantSendsBeforeRefusal`.
  action mutantStepSendsBeforeRefusal: bool = any {
    startWith(RefusedStart, Panics, Quiet),
    mutantSendsBeforeRefusal,
    goOn,
  }

  // fraktor-added: walks that take `mutantSendsBehindPanic`.
  action mutantStepSendsBehindPanic: bool = any {
    startWith(RefusedHandOn, Panics, Quiet),
    mutantSendsBehindPanic,
    goOn,
  }

  // fraktor-added: walks that take `mutantIgnoresUnkeptFailure`.
  action mutantStepIgnoresUnkeptFailure: bool = any {
    startWith(UnkeptNotice, Panics, Quiet),
    mutantIgnoresUnkeptFailure,
    goOn,
  }

  // fraktor-added: walks that take `mutantLeavesRunOfStoppedActor`.
  action mutantStepLeavesRunOfStoppedActor: bool = any {
    startWith(LeftMessage, Panics, Quiet),
    mutantLeavesRunOfStoppedActor,
    goOn,
  }

  // fraktor-added: walks that take `mutantUncaughtReachesSender`.
  action mutantStepUncaughtReachesSender: bool = any {
    startWith(UncaughtError, Panics, Quiet),
    mutantUncaughtReachesSender,
    goOn,
  }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    (state.progress == Unstarted or state.progress == Running) implies state.nextHandled == 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:136-148
  run handlerPanicReachesOutsideSenderTest = init
    .then(startWith(OutsideSend, Panics, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.raised == ByHandler and state.dropped == 1 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 1 and state.othersHandled == 1 and invariant)

  // fraktor-added: only the thrown value fails, as it is dropped.
  run dropPanicOfFailureStaysInsideTest = init
    .then(startWith(OutsideSend, Returns, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.raised == NoPanic and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  run handlerPanicAtRefusalIsNoSecondReportTest = init
    .then(startWith(RefusedSend, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.raised == ByHandler and state.reports == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:172-179
  run handlerPanicAtFailedCheckIsNoSecondReportTest = init
    .then(startWith(FailedCheck, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.raised == ByHandler and state.reports == 1 and state.dropped == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
  run handlerPanicAtFailedTaskReachesCallerTest = init
    .then(startWith(FailedTask, Panics, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.raised == ByHandler and state.reports == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:579-581
  run handlerPanicFailsSendingActorTest = init
    .then(startWith(ActorSend, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.starts == 2 and state.stops == 1 and state.raised == NoPanic and invariant)
    .then(goOn)
    .expect(state.nextHandled == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-116
  run handlerPanicFailsWatcherTest = init
    .then(startWith(OwnNotice, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.starts == 2 and state.stops == 1 and invariant)
    .then(goOn)
    .expect(state.othersHandled == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:235-245
  run handlerPanicStopsFailedActorTest = init
    .then(startWith(FailedNotice, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.emergencies == 1 and state.stops == 1 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 0 and state.othersHandled == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-64
  run handlerPanicAtTimedSendFailsNobodyTest = init
    .then(startWith(TimedSend, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.starts == 1 and state.stops == 0 and state.raised == NoPanic and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  run handlerPanicAtHeldSendFailsGuardianTest = init
    .then(startWith(HeldSend, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.starts == 1 and state.stops == 1 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 0 and state.othersHandled == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:129-131
  run refusedStartSendsNothingTest = init
    .then(startWith(RefusedStart, Panics, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.reports == 0 and state.guardian == FailsByRefusal and state.starts == 0 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 0 and state.othersHandled == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  run handlerPanicAtRefusedRunLosesTheRestTest = init
    .then(startWith(RefusedHandOn, Panics, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.heldHandled == 0 and state.guardian == FailsByHandler and state.stops == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
  run refusedRunDoesNotKeepTheRestTest = init
    .then(startWith(RefusedHandOn, Returns, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.heldHandled == KEPT and state.guardian == Unharmed and state.reports == 1 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 1 and state.othersHandled == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:541-544
  run handlerPanicWithoutValueFailsWatcherTest = init
    .then(startWith(UnkeptNotice, Panics, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.starts == 2 and state.stops == 1 and state.dropped == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/EventStream.scala:51-54
  run handlerPanicAtTypedEventReachesPublisherTest = init
    .then(startWith(TypedEvent, Panics, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.raised == ByHandler and state.reports == 1 and state.dropped == 1 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 1 and state.othersHandled == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:327-345
  run handlerPanicAtLeftMessageStaysInRunTest = init
    .then(startWith(LeftMessage, Panics, PanicsInDrop))
    .then(raiseFailure)
    .expect(state.raised == NoPanic and state.stops == 1 and state.dropped == 1 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 0 and state.othersHandled == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:875-880
  run handlerPanicAtUncaughtErrorReachesNobodyTest = init
    .then(startWith(UncaughtError, Panics, Quiet))
    .then(raiseFailure)
    .expect(state.raised == NoPanic and state.stops == 0 and invariant)
    .then(goOn)
    .expect(state.nextHandled == 1 and invariant)

  // fraktor-added: negative control breaks `handlerPanicReachesSender`.
  run mutantSwallowsHandlerPanicTest = init
    .then(startWith(OutsideSend, Panics, Quiet))
    .then(mutantSwallowsHandlerPanic)
    .expect(not(handlerPanicReachesSender(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropStaysInside`.
  run mutantLeaksDropPanicTest = init
    .then(startWith(OutsideSend, Returns, PanicsInDrop))
    .then(mutantLeaksDropPanic)
    .expect(not(dropStaysInside(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `handlerPanicReachesSender`.
  run mutantDropReplacesHandlerPanicTest = init
    .then(startWith(OutsideSend, Panics, PanicsInDrop))
    .then(mutantDropReplacesHandlerPanic)
    .expect(not(handlerPanicReachesSender(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `dropStaysInside`.
  run mutantTaskLeaksDropPanicTest = init
    .then(startWith(FailedTask, Returns, PanicsInDrop))
    .then(mutantTaskLeaksDropPanic)
    .expect(not(dropStaysInside(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `valueIsGone`.
  run mutantKeepsValueTest = init
    .then(startWith(UncaughtError, Returns, Quiet))
    .then(mutantKeepsValue)
    .expect(not(valueIsGone(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `failureIsReportedOnce`.
  run mutantReportsRefusalTwiceTest = init
    .then(startWith(RefusedSend, Panics, Quiet))
    .then(mutantReportsRefusalTwice)
    .expect(not(failureIsReportedOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `failureIsReportedOnce`.
  run mutantReportsCheckTwiceTest = init
    .then(startWith(FailedCheck, Panics, Quiet))
    .then(mutantReportsCheckTwice)
    .expect(not(failureIsReportedOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `actorMeetsItsFate`.
  run mutantSparesSendingActorTest = init
    .then(startWith(ActorSend, Panics, Quiet))
    .then(mutantSparesSendingActor)
    .expect(not(actorMeetsItsFate(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `actorMeetsItsFate`.
  run mutantNoticeEndsSystemTest = init
    .then(startWith(OwnNotice, Panics, Quiet))
    .then(mutantNoticeEndsSystem)
    .expect(not(actorMeetsItsFate(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `actorMeetsItsFate`.
  run mutantSkipsEmergencyStopTest = init
    .then(startWith(FailedNotice, Panics, Quiet))
    .then(mutantSkipsEmergencyStop)
    .expect(not(actorMeetsItsFate(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `actorMeetsItsFate`.
  run mutantTimerEndsSystemTest = init
    .then(startWith(TimedSend, Panics, Quiet))
    .then(mutantTimerEndsSystem)
    .expect(not(actorMeetsItsFate(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `actorMeetsItsFate`.
  run mutantHeldActorNeverStartsTest = init
    .then(startWith(HeldSend, Panics, Quiet))
    .then(mutantHeldActorNeverStarts)
    .expect(not(actorMeetsItsFate(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `guardianFailsWithFirst`.
  run mutantSendsBeforeRefusalTest = init
    .then(startWith(RefusedStart, Panics, Quiet))
    .then(mutantSendsBeforeRefusal)
    .expect(not(guardianFailsWithFirst(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingIsSentBehindPanic`.
  run mutantSendsBehindPanicTest = init
    .then(startWith(RefusedHandOn, Panics, Quiet))
    .then(mutantSendsBehindPanic)
    .expect(not(nothingIsSentBehindPanic(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `actorMeetsItsFate`.
  run mutantIgnoresUnkeptFailureTest = init
    .then(startWith(UnkeptNotice, Panics, Quiet))
    .then(mutantIgnoresUnkeptFailure)
    .expect(not(actorMeetsItsFate(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `failureIsReportedOnce`.
  run mutantReportsTypedEventTwiceTest = init
    .then(startWith(TypedEvent, Panics, Quiet))
    .then(mutantReportsTypedEventTwice)
    .expect(not(failureIsReportedOnce(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `handlerPanicReachesSender`.
  run mutantLeavesRunOfStoppedActorTest = init
    .then(startWith(LeftMessage, Panics, Quiet))
    .then(mutantLeavesRunOfStoppedActor)
    .expect(not(handlerPanicReachesSender(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `handlerPanicReachesSender`.
  run mutantUncaughtReachesSenderTest = init
    .then(startWith(UncaughtError, Panics, Quiet))
    .then(mutantUncaughtReachesSender)
    .expect(not(handlerPanicReachesSender(view(state))) and not(invariant))
}
