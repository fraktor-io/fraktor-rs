// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between an actor that is done with a message or with the error of a failure, and the
// drop of that value (#3907).
//
// Pekko sets `currentMessage` to `null` once `receive` returns, and leaves the message to the
// garbage collector. A message that failed the actor stays the current one until the next
// envelope takes its place. The error of a failure goes the same way, once the supervisor has
// decided on it and the child has resumed. Rust drops each of them on the thread of the actor
// that holds the last reference, and a `Drop` of the user may panic. Every value of this model
// does.
//
// The failure of a failed restart holds the error of the restart, and the one that led to it. After
// two failed restarts in a row it holds three. Its supervisor drops all of them at once: once it has
// decided, with its next message, or with the incarnation that keeps them, as it stops or restarts.
// When the next restart succeeds, the child itself may hold them last. Each one goes under a catcher
// of its own: a second panic behind the first in the same catcher would end the process.
//
// An error may also be raised around another one, which is its cause. The two go one by one as well,
// for each error of a failure, and whether or not the supervisor logs the failure. The event of a
// logged failure holds both. Its last holder may be a logger, a subscriber or a queue, which knows
// nothing of the values in it. So the event lets go of them one by one, and keeps every panic inside
// (#3944). An error that `preRestart` or `postStop` ends with is only logged, and the actor itself
// drops it then. In a handled message, the panic of a cause is published also when the error above it
// does not panic.
//
// A system message that finds the mailbox of its target closed becomes a dead letter. A `Failed`, a
// `Recreate` or a `Resume` takes its error and the cause of it along. Every subscriber shares the dead
// letter, and there may be none, so nobody knows who drops it last. It keeps both panics inside, as the
// event of a logged failure does (#3995).
//
// The panic of a drop is published as an `Error` of the actor that dropped the value. It is no
// failure: no supervisor decides on it, and the actor goes on with its state. A `receive` that
// panics still is one.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:587-601, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:603-609, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:737-745, actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:404-427, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:350-368, actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:54-65
// spec: actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorHierarchySpec.scala:817-831
// Differences: a value may fail as it is dropped, which the garbage collector never does.
module handled_message_drop_rules {
  // fraktor-added: a message that the actor handles. `Told` comes by `tell`, `Selected` in the envelope of a selection, `Identified` is the identifier of an `Identify`, and `Caused` is the cause of an error that comes by `tell` and does not panic itself.
  type Kind = Told | Selected | Identified | Caused

  // fraktor-added: how `receive` fails with a message that the actor then keeps.
  type Failing = Returned | Panicked

  // fraktor-added: who holds the error of a failed child last. The child was resumed, was resumed before it had an instance, or has asked for its stop. The guardian has stopped the child, or no longer knows it.
  type Holder = ResumedChild | UncreatedChild | LeavingChild | DecidingGuardian | UnawareGuardian

  // fraktor-added: the actor that the last `Error` names.
  type Source = Nobody | Target | Child | Guardian | Parent | Keeper | Listener

  // fraktor-added: who stops a child whose restarts fail. The guardian drops the errors once it has decided, and the parent does so with its next message.
  type Supervisor = StoppingGuardian | StoppingParent

  // fraktor-added: what makes an actor let go of an error that was raised around another one. `/user` has stopped the child, whose restart has failed the same way or not. The supervisor stops or restarts while it keeps the failure. The child has restarted.
  type Cleanup = GuardianDecides | RestartFails | KeeperStops | KeeperRestarts | ChildRecovers

  // fraktor-added: the hook that ends with an error on which nobody decides.
  type Hook = PreRestart | PostStop

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/sysmsg/SystemMessage.scala:231-274
  // The system message that takes an error with a cause into a dead letter.
  type Letter = FailedLetter | RecreateLetter | ResumeLetter

  // fraktor-added: what the values of the actors show outside. `hushed` counts the panics that stayed inside a drop, and `heard` the values that went with an event of the log or with a dead letter.
  type Contract = {
    isStarted: bool,
    given: int,
    keepsFailed: bool,
    dropped: int,
    errors: int,
    hushed: int,
    heard: int,
    failures: int,
    decisions: int,
    instances: int,
    othersRun: bool,
  }

  // fraktor-added: every value is gone, but for the last message that failed the actor.
  pure def onlyTheFailedMessageStays(c: Contract): bool =
    c.dropped + (if (c.keepsFailed) 1 else 0) == c.given

  // fraktor-added: the panics that stay inside are those of the values that went with an event (#3944).
  pure def onlyEventsHushPanics(c: Contract): bool = c.hushed == c.heard

  // fraktor-added: the panic of each drop is published once, unless it stayed inside.
  pure def everyPanicIsPublished(c: Contract): bool = c.errors + c.hushed == c.dropped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  pure def onlyReceiveFailsTheActor(c: Contract): bool = c.decisions == c.failures

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153
  pure def actorGoesOn(c: Contract): bool = c.instances == (if (c.isStarted) 1 else 0)

  // fraktor-added: the drop of one value never ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all six rules together.
  pure def contractHolds(c: Contract): bool = and {
    onlyTheFailedMessageStays(c),
    everyPanicIsPublished(c),
    onlyEventsHushPanics(c),
    onlyReceiveFailsTheActor(c),
    actorGoesOn(c),
    systemGoesOn(c),
  }
}

module handled_message_drop_boundary {
  import handled_message_drop_rules.*

  // fraktor-added: every message that the actor handles.
  pure val KINDS: Set[Kind] = Set(Told, Selected, Identified, Caused)

  // fraktor-added: every actor that may hold the error of a child last.
  pure val HOLDERS: Set[Holder] = Set(ResumedChild, UncreatedChild, LeavingChild, DecidingGuardian, UnawareGuardian)

  // fraktor-added: every supervisor that may hold the errors of failed restarts last.
  pure val SUPERVISORS: Set[Supervisor] = Set(StoppingGuardian, StoppingParent)

  // fraktor-added: how many restarts of a child fail in a row before its supervisor stops it.
  pure val RESTARTS: Set[int] = Set(1, 2)

  // fraktor-added: how many restarts of a child fail before one succeeds.
  pure val RECOVERIES: Set[int] = Set(0, 1)

  // fraktor-added: every way to let go of an error with a cause.
  pure val CLEANUPS: Set[Cleanup] = Set(GuardianDecides, RestartFails, KeeperStops, KeeperRestarts, ChildRecovers)

  // fraktor-added: every hook that may end with an error on which nobody decides.
  pure val HOOKS: Set[Hook] = Set(PreRestart, PostStop)

  // fraktor-added: every system message that takes an error along.
  pure val LETTERS: Set[Letter] = Set(FailedLetter, RecreateLetter, ResumeLetter)

  // fraktor-added: whether the actor runs. It is `Gone` when a panic has left an actor.
  type Progress = Unstarted | Running | Gone

  // fraktor-added: the actor, and what the system has shown of the values so far. `resumed` counts the children that go on behind their error, and `logged` the events that tell of a failure with a cause.
  type State = {
    progress: Progress,
    keepsFailed: bool,
    given: int,
    failures: int,
    handled: int,
    answers: int,
    dropped: int,
    errors: int,
    hushed: int,
    heard: int,
    source: Source,
    decisions: int,
    childDecisions: int,
    resumed: int,
    logged: int,
    instances: int,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no actor yet.
  pure val initial: State = {
    progress: Unstarted,
    keepsFailed: false,
    given: 0,
    failures: 0,
    handled: 0,
    answers: 0,
    dropped: 0,
    errors: 0,
    hushed: 0,
    heard: 0,
    source: Nobody,
    decisions: 0,
    childDecisions: 0,
    resumed: 0,
    logged: 0,
    instances: 0,
    othersRun: true,
  }

  // fraktor-added: the actor has started and has got no message.
  pure def fresh: State = { ...initial, progress: Running, instances: 1 }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    isStarted: s.progress != Unstarted,
    given: s.given,
    keepsFailed: s.keepsFailed,
    dropped: s.dropped,
    errors: s.errors,
    hushed: s.hushed,
    heard: s.heard,
    failures: s.failures,
    decisions: s.decisions,
    instances: s.instances,
    othersRun: s.othersRun,
  }

  // fraktor-added: `source` drops one value under the catcher.
  pure def released(s: State, source: Source): State =
    { ...s, dropped: s.dropped + 1, errors: s.errors + 1, source: source }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  pure def withoutFailed(s: State): State =
    if (s.keepsFailed) { ...released(s, Target), keepsFailed: false } else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:587-609
  pure def behindHandled(s: State, kind: Kind): State = {
    val gone = released(withoutFailed(s), Target)
    { ...gone, given: s.given + 1, handled: s.handled + (if (kind == Identified) 0 else 1) }
  }

  // fraktor-added: the actor has answered a message without a value.
  pure def behindAnswer(s: State): State = { ...withoutFailed(s), answers: s.answers + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153
  pure def behindFailure(s: State): State = {
    ...withoutFailed(s),
    keepsFailed: true,
    given: s.given + 1,
    failures: s.failures + 1,
    decisions: s.decisions + 1,
  }

  // fraktor-added: a selection of a timer has failed the actor. The message of the timer is the current one then, so nobody keeps the selection.
  pure def behindTimer(s: State): State = {
    ...released(withoutFailed(s), Target),
    given: s.given + 1,
    failures: s.failures + 1,
    decisions: s.decisions + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
  pure def behindFailureOfChild(s: State): State = {
    ...withoutFailed(s),
    childDecisions: s.childDecisions + 1,
  }

  // fraktor-added: whether a supervisor decides on the failure. A child that leaves has its stop queued, and the guardian drops the failure of a child that it no longer knows.
  pure def isDecided(holder: Holder): bool = not(Set(LeavingChild, UnawareGuardian).contains(holder))

  // fraktor-added: whether the child handles messages behind its failure.
  pure def goesOn(holder: Holder): bool = Set(ResumedChild, UncreatedChild).contains(holder)

  // fraktor-added: the actor that drops the error.
  pure def sourceOf(holder: Holder): Source =
    if (Set(DecidingGuardian, UnawareGuardian).contains(holder)) Guardian else Child

  // fraktor-added: another child has failed with an error that is a value, and `holder` has dropped that error.
  pure def behindError(s: State, holder: Holder): State = {
    val decided = if (isDecided(holder)) 1 else 0
    {
      ...released(s, sourceOf(holder)),
      given: s.given + 1,
      failures: s.failures + decided,
      decisions: s.decisions + decided,
      resumed: s.resumed + (if (goesOn(holder)) 1 else 0),
    }
  }

  // fraktor-added: the actor that drops the errors of failed restarts.
  pure def stopperOf(supervisor: Supervisor): Source = match supervisor {
    | StoppingGuardian => Guardian
    | StoppingParent => Parent
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  pure def errorsOf(restarts: int): int = restarts + 1

  // fraktor-added: a child and its next `restarts` have failed with an error each, and `source` has dropped them one by one. The model counts the last decision as the one of the whole act.
  pure def behindRestarts(s: State, source: Source, restarts: int): State = {
    ...s,
    given: s.given + errorsOf(restarts),
    failures: s.failures + 1,
    dropped: s.dropped + errorsOf(restarts),
    errors: s.errors + errorsOf(restarts),
    source: source,
    decisions: s.decisions + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-114
  pure def behindRecovery(s: State, restarts: int): State =
    { ...behindRestarts(s, Child, restarts), resumed: s.resumed + 1 }

  // fraktor-added: how many errors with a cause the child has failed with.
  pure def failuresOf(cleanup: Cleanup): int = if (cleanup == RestartFails) 2 else 1

  // fraktor-added: the actor that lets go of them.
  pure def dropperOf(cleanup: Cleanup): Source = match cleanup {
    | GuardianDecides => Guardian
    | RestartFails => Guardian
    | KeeperStops => Keeper
    | KeeperRestarts => Keeper
    | ChildRecovers => Child
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/FaultHandling.scala:404-427
  pure def logsOf(cleanup: Cleanup): int = if (cleanup == KeeperRestarts) 0 else failuresOf(cleanup)

  // fraktor-added: a child has failed with errors that were each raised around another one, and all of them are gone one by one. A supervisor that restarts has failed before it logs the failure.
  pure def behindNested(s: State, cleanup: Cleanup, isLogged: bool): State = {
    val values = 2 * failuresOf(cleanup)
    {
      ...s,
      given: s.given + values,
      failures: s.failures + 1,
      dropped: s.dropped + values,
      errors: s.errors + values,
      source: dropperOf(cleanup),
      decisions: s.decisions + 1,
      resumed: s.resumed + (if (cleanup == ChildRecovers) 1 else 0),
      logged: s.logged + (if (isLogged) logsOf(cleanup) else 0),
    }
  }

  // fraktor-added: a subscriber has dropped the event of such a failure. Every panic stays inside the event (#3944).
  pure def behindHeard(s: State, isCauseAlone: bool): State = {
    val values = if (isCauseAlone) 1 else 2
    {
      ...s,
      given: s.given + values,
      failures: s.failures + 1,
      dropped: s.dropped + values,
      hushed: s.hushed + values,
      heard: s.heard + values,
      decisions: s.decisions + 1,
      logged: s.logged + 1,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:54-65
  // A dead letter has gone with an error and its cause. Nobody fails, and every panic stays inside (#3995).
  pure def behindLetter(s: State): State =
    { ...s, given: s.given + 2, dropped: s.dropped + 2, hushed: s.hushed + 2, heard: s.heard + 2 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-118
  pure def behindHook(s: State, hook: Hook): State = {
    val restarted = if (hook == PreRestart) 1 else 0
    {
      ...s,
      given: s.given + 2,
      failures: s.failures + restarted,
      dropped: s.dropped + 2,
      errors: s.errors + 2,
      source: Child,
      decisions: s.decisions + restarted,
      resumed: s.resumed + restarted,
      logged: s.logged + 1,
    }
  }

  // fraktor-added: one value is dropped outside of the catcher. The panic leaves the actor, nobody hears of it, and the process ends.
  pure def escaped(s: State): State =
    { ...s, progress: Gone, dropped: s.dropped + 1, othersRun: false }

  // fraktor-added: the actor drops a handled message of `kind` outside of the catcher.
  pure def handledEscaped(kind: Kind): State =
    { ...escaped(fresh), given: 1, handled: if (kind == Identified) 0 else 1 }

  // fraktor-added: `holder` drops the error of a child outside of the catcher.
  pure def errorEscaped(holder: Holder): State = {
    val decided = if (isDecided(holder)) 1 else 0
    { ...escaped(fresh), given: 1, failures: decided, decisions: decided }
  }

  // fraktor-added: the errors of `restarts` are dropped under a single catcher. Each next one is dropped, and panics, while the panic before it is on its way. That ends the process, and nobody hears of any of them.
  pure def restartsShareCatcher(restarts: int): State = {
    ...fresh,
    progress: Gone,
    given: errorsOf(restarts),
    failures: 1,
    dropped: errorsOf(restarts),
    decisions: 1,
    othersRun: false,
  }

  // fraktor-added: no actor yet.
  action init: bool = state' = initial

  // fraktor-added: starts the actor under a supervisor that resumes it.
  action start: bool = all {
    state.progress == Unstarted,
    state' = fresh,
  }

  // fraktor-added: the actor handles a message with a value.
  action handleOf(kind: Kind): bool = all {
    state.progress == Running,
    state' = behindHandled(state, kind),
  }

  // fraktor-added: the actor handles a message of any kind.
  action handle: bool = {
    nondet kind = KINDS.oneOf()
    handleOf(kind)
  }

  // fraktor-added: the actor handles a message whose drop does nothing.
  action answer: bool = all {
    state.progress == Running,
    state' = behindAnswer(state),
  }

  // fraktor-added: `receive` fails with a message that holds a value, and the supervisor resumes the actor.
  action failWith(failing: Failing): bool = all {
    state.progress == Running,
    Set(Returned, Panicked).contains(failing),
    state' = behindFailure(state),
  }

  // fraktor-added: `receive` fails in either way.
  action failReceive: bool = {
    nondet failing = Set(Returned, Panicked).oneOf()
    failWith(failing)
  }

  // fraktor-added: a timer sends the actor a selection that nobody can resolve, which fails the actor.
  action failByTimer: bool = all {
    state.progress == Running,
    state' = behindTimer(state),
  }

  // fraktor-added: a child fails, and its failure becomes the current message of the actor.
  action failChild: bool = all {
    state.progress == Running,
    state' = behindFailureOfChild(state),
  }

  // fraktor-added: another child fails with an error that is a value, which `holder` drops last.
  action endErrorOf(holder: Holder): bool = all {
    state.progress == Running,
    state' = behindError(state, holder),
  }

  // fraktor-added: any holder drops the error of a child.
  action endError: bool = {
    nondet holder = HOLDERS.oneOf()
    endErrorOf(holder)
  }

  // fraktor-added: another child and its next `restarts` fail with errors that are values, all of which `supervisor` drops.
  action failRestartsOf(supervisor: Supervisor, restarts: int): bool = all {
    state.progress == Running,
    state' = behindRestarts(state, stopperOf(supervisor), restarts),
  }

  // fraktor-added: any supervisor drops the errors of one failed restart, or of two in a row.
  action failRestarts: bool = {
    nondet supervisor = SUPERVISORS.oneOf()
    nondet restarts = RESTARTS.oneOf()
    failRestartsOf(supervisor, restarts)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  action stopKeeperOf(restarts: int): bool = all {
    state.progress == Running,
    state' = behindRestarts(state, Keeper, restarts),
  }

  // fraktor-added: a supervisor has stopped a child whose restarts failed, and stops before it gets another message.
  action stopKeeper: bool = {
    nondet restarts = RESTARTS.oneOf()
    stopKeeperOf(restarts)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:737-740
  action restartKeeperOf(restarts: int): bool = all {
    state.progress == Running,
    state' = behindRestarts(state, Keeper, restarts),
  }

  // fraktor-added: a supervisor fails as it decides on a child whose restarts failed, and is restarted.
  action restartKeeper: bool = {
    nondet restarts = RESTARTS.oneOf()
    restartKeeperOf(restarts)
  }

  // fraktor-added: a child whose first `restarts` failed is restarted once more, and holds the errors last.
  action recoverChildOf(restarts: int): bool = all {
    state.progress == Running,
    state' = behindRecovery(state, restarts),
  }

  // fraktor-added: a restart of a child succeeds, the first one or the one behind a failed one.
  action recoverChild: bool = {
    nondet restarts = RECOVERIES.oneOf()
    recoverChildOf(restarts)
  }

  // fraktor-added: another child fails with an error that was raised around another one, and `cleanup` lets go of both.
  action endNestedOf(cleanup: Cleanup, isLogged: bool): bool = all {
    state.progress == Running,
    state' = behindNested(state, cleanup, isLogged),
  }

  // fraktor-added: any cleanup lets go of them, with and without a log of the failure.
  action endNested: bool = {
    nondet cleanup = CLEANUPS.oneOf()
    nondet isLogged = Set(false, true).oneOf()
    endNestedOf(cleanup, isLogged)
  }

  // fraktor-added: a subscriber holds the event of such a failure last. Either both errors panic, or the cause alone does.
  action hearNestedOf(isCauseAlone: bool): bool = all {
    state.progress == Running,
    state' = behindHeard(state, isCauseAlone),
  }

  // fraktor-added: a subscriber holds the event last, whichever of the errors panic.
  action hearNested: bool = {
    nondet isCauseAlone = Set(false, true).oneOf()
    hearNestedOf(isCauseAlone)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  action failHookOf(hook: Hook): bool = all {
    state.progress == Running,
    state' = behindHook(state, hook),
  }

  // fraktor-added: either hook of another child ends with an error that was raised around another one.
  action failHook: bool = {
    nondet hook = HOOKS.oneOf()
    failHookOf(hook)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:54-65
  action buryNestedOf(letter: Letter, hasReader: bool): bool = all {
    state.progress == Running,
    LETTERS.contains(letter) and Set(false, true).contains(hasReader),
    state' = behindLetter(state),
  }

  // fraktor-added: any such message finds the mailbox of its target closed. A subscriber holds the dead letter last, or nobody listens.
  action buryNested: bool = {
    nondet letter = LETTERS.oneOf()
    nondet hasReader = Set(false, true).oneOf()
    buryNestedOf(letter, hasReader)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start,
    handle,
    answer,
    failReceive,
    failByTimer,
    failChild,
    endError,
    failRestarts,
    stopKeeper,
    restartKeeper,
    recoverChild,
    endNested,
    hearNested,
    failHook,
    buryNested,
  }

  // fraktor-added: walks that only let go of errors with a cause, with and without a failed message that the actor keeps.
  action nestedStep: bool = any { start, failReceive, endNested, hearNested, failHook, buryNested }

  // fraktor-added: a broken step of an actor that has got no message.
  action mutantOf(broken: State): bool = all {
    state == fresh,
    state' = broken,
  }

  // fraktor-added: a broken step of an actor that keeps a failed message.
  action mutantBehindFailureOf(broken: State): bool = all {
    state == behindFailure(fresh),
    state' = broken,
  }

  // fraktor-added: negative control, a handled message is dropped outside of the catcher (#3907).
  action mutantHandledEscapes: bool = mutantOf(handledEscaped(Told))

  // fraktor-added: negative control, the envelope of a selection is dropped outside of the catcher.
  action mutantSelectedEscapes: bool = mutantOf(handledEscaped(Selected))

  // fraktor-added: negative control, the identifier of an `Identify` is dropped outside of the catcher.
  action mutantIdentifiedEscapes: bool = mutantOf(handledEscaped(Identified))

  // fraktor-added: negative control, the selection of a timer is dropped outside of the catcher as it fails the actor.
  action mutantTimerSelectionEscapes: bool = mutantOf({ ...escaped(fresh), given: 1 })

  // fraktor-added: negative control, a resumed child drops its error outside of the catcher.
  action mutantResumedErrorEscapes: bool = mutantOf(errorEscaped(ResumedChild))

  // fraktor-added: negative control, a child that is resumed before it has an instance drops its error outside of the catcher.
  action mutantUncreatedErrorEscapes: bool = mutantOf(errorEscaped(UncreatedChild))

  // fraktor-added: negative control, a child that has asked for its stop drops its error outside of the catcher.
  action mutantLeavingErrorEscapes: bool = mutantOf(errorEscaped(LeavingChild))

  // fraktor-added: negative control, the guardian drops the error that it has decided on outside of the catcher.
  action mutantDecidedErrorEscapes: bool = mutantOf(errorEscaped(DecidingGuardian))

  // fraktor-added: negative control, the guardian drops the error of a child that it no longer knows outside of the catcher.
  action mutantUnawareErrorEscapes: bool = mutantOf(errorEscaped(UnawareGuardian))

  // fraktor-added: negative control, the guardian drops the errors of two failed restarts under a single catcher.
  action mutantRestartErrorsShareCatcher: bool = mutantOf(restartsShareCatcher(2))

  // fraktor-added: negative control, the next message of a parent drops the errors of a failed restart under a single catcher.
  action mutantReplacedErrorsShareCatcher: bool = mutantOf(restartsShareCatcher(1))

  // fraktor-added: negative control, a supervisor that stops drops the errors of a failed restart under a single catcher.
  action mutantStoppedErrorsShareCatcher: bool = mutantOf(restartsShareCatcher(1))

  // fraktor-added: negative control, a supervisor that restarts drops the errors of two failed restarts under a single catcher.
  action mutantRestartedErrorsShareCatcher: bool = mutantOf(restartsShareCatcher(2))

  // fraktor-added: negative control, a child whose second restart succeeds drops the errors at once.
  action mutantRecoveredErrorsShareCatcher: bool = mutantOf(restartsShareCatcher(1))

  // fraktor-added: negative control, the guardian drops an error and the one below it under a single catcher.
  action mutantNestedErrorsShareCatcher: bool = mutantOf(restartsShareCatcher(1))

  // fraktor-added: negative control, a supervisor that stops drops an error that it has logged and the one below it under a single catcher.
  action mutantKeptNestedErrorsShareCatcher: bool = mutantOf({ ...restartsShareCatcher(1), logged: 1 })

  // fraktor-added: negative control, the second panic leaves the drop of an event while the first one is on its way.
  action mutantHeardErrorsShareDrop: bool = mutantOf({ ...restartsShareCatcher(1), logged: 1 })

  // fraktor-added: negative control, an actor that has stopped drops the error of its last hook outside of the catcher.
  action mutantHookErrorsEscape: bool =
    mutantOf({ ...restartsShareCatcher(1), failures: 0, decisions: 0, logged: 1 })

  // fraktor-added: negative control, the supervisor decides on the panic of a drop.
  action mutantDropFailsActor: bool = mutantOf({ ...behindHandled(fresh, Told), decisions: 1 })

  // fraktor-added: negative control, nobody hears of the panic of a drop.
  action mutantDropIsSilent: bool = mutantOf({ ...behindHandled(fresh, Told), errors: 0, source: Nobody })

  // fraktor-added: negative control, the panic of a cause stays inside the drop of a handled error that does not panic itself.
  action mutantCauseIsHushed: bool =
    mutantOf({ ...behindHandled(fresh, Caused), errors: 0, hushed: 1, source: Nobody })

  // fraktor-added: negative control, the panic of a value leaves the drop of an event, and the subscriber publishes it.
  action mutantHeardPanicGoesOn: bool =
    mutantOf({ ...behindHeard(fresh, true), errors: 1, hushed: 0, source: Listener })

  // fraktor-added: negative control, a dead letter drops both errors in one go, and the second one panics into the unwind of the first one (#3995).
  action mutantLetterErrorsShareDrop: bool =
    mutantOf({ ...restartsShareCatcher(1), failures: 0, decisions: 0 })

  // fraktor-added: negative control, the panic of an error leaves the dead letter, and the subscriber publishes it.
  action mutantLetterPanicGoesOn: bool =
    mutantOf({ ...behindLetter(fresh), errors: 1, hushed: 1, source: Listener })

  // fraktor-added: negative control, a `receive` that panics counts as a drop that does.
  action mutantPanicPassesForDrop: bool = mutantOf({ ...released(fresh, Target), given: 1, failures: 1 })

  // fraktor-added: negative control, a supervisor decides on the error of a child that has asked for its stop.
  action mutantLeavingErrorIsDecided: bool = mutantOf({ ...behindError(fresh, LeavingChild), decisions: 1 })

  // fraktor-added: negative control, the next message of a resumed actor drops the failed one outside of the catcher (#3907).
  action mutantResumedEscapes: bool = mutantBehindFailureOf({ ...escaped(behindFailure(fresh)), keepsFailed: false })

  // fraktor-added: negative control, the failure of a child drops the failed message outside of the catcher.
  action mutantReplacedEscapes: bool = mutantBehindFailureOf({ ...escaped(behindFailure(fresh)), keepsFailed: false })

  // fraktor-added: negative control, the failed message outlives the next one.
  action mutantFailedMessageStays: bool = mutantBehindFailureOf({ ...behindFailure(fresh), answers: 1 })

  // fraktor-added: walks that take `mutantHandledEscapes`.
  action mutantStepHandledEscapes: bool = any { start, mutantHandledEscapes }

  // fraktor-added: walks that take `mutantSelectedEscapes`.
  action mutantStepSelectedEscapes: bool = any { start, mutantSelectedEscapes }

  // fraktor-added: walks that take `mutantIdentifiedEscapes`.
  action mutantStepIdentifiedEscapes: bool = any { start, mutantIdentifiedEscapes }

  // fraktor-added: walks that take `mutantTimerSelectionEscapes`.
  action mutantStepTimerSelectionEscapes: bool = any { start, mutantTimerSelectionEscapes }

  // fraktor-added: walks that take `mutantResumedErrorEscapes`.
  action mutantStepResumedErrorEscapes: bool = any { start, mutantResumedErrorEscapes }

  // fraktor-added: walks that take `mutantUncreatedErrorEscapes`.
  action mutantStepUncreatedErrorEscapes: bool = any { start, mutantUncreatedErrorEscapes }

  // fraktor-added: walks that take `mutantLeavingErrorEscapes`.
  action mutantStepLeavingErrorEscapes: bool = any { start, mutantLeavingErrorEscapes }

  // fraktor-added: walks that take `mutantDecidedErrorEscapes`.
  action mutantStepDecidedErrorEscapes: bool = any { start, mutantDecidedErrorEscapes }

  // fraktor-added: walks that take `mutantUnawareErrorEscapes`.
  action mutantStepUnawareErrorEscapes: bool = any { start, mutantUnawareErrorEscapes }

  // fraktor-added: walks that take `mutantRestartErrorsShareCatcher`.
  action mutantStepRestartErrorsShareCatcher: bool = any { start, mutantRestartErrorsShareCatcher }

  // fraktor-added: walks that take `mutantReplacedErrorsShareCatcher`.
  action mutantStepReplacedErrorsShareCatcher: bool = any { start, mutantReplacedErrorsShareCatcher }

  // fraktor-added: walks that take `mutantStoppedErrorsShareCatcher`.
  action mutantStepStoppedErrorsShareCatcher: bool = any { start, mutantStoppedErrorsShareCatcher }

  // fraktor-added: walks that take `mutantRestartedErrorsShareCatcher`.
  action mutantStepRestartedErrorsShareCatcher: bool = any { start, mutantRestartedErrorsShareCatcher }

  // fraktor-added: walks that take `mutantRecoveredErrorsShareCatcher`.
  action mutantStepRecoveredErrorsShareCatcher: bool = any { start, mutantRecoveredErrorsShareCatcher }

  // fraktor-added: walks that take `mutantNestedErrorsShareCatcher`.
  action mutantStepNestedErrorsShareCatcher: bool = any { start, mutantNestedErrorsShareCatcher }

  // fraktor-added: walks that take `mutantKeptNestedErrorsShareCatcher`.
  action mutantStepKeptNestedErrorsShareCatcher: bool = any { start, mutantKeptNestedErrorsShareCatcher }

  // fraktor-added: walks that take `mutantHeardErrorsShareDrop`.
  action mutantStepHeardErrorsShareDrop: bool = any { start, mutantHeardErrorsShareDrop }

  // fraktor-added: walks that take `mutantHookErrorsEscape`.
  action mutantStepHookErrorsEscape: bool = any { start, mutantHookErrorsEscape }

  // fraktor-added: walks that take `mutantDropFailsActor`.
  action mutantStepDropFailsActor: bool = any { start, mutantDropFailsActor }

  // fraktor-added: walks that take `mutantDropIsSilent`.
  action mutantStepDropIsSilent: bool = any { start, mutantDropIsSilent }

  // fraktor-added: walks that take `mutantCauseIsHushed`.
  action mutantStepCauseIsHushed: bool = any { start, mutantCauseIsHushed }

  // fraktor-added: walks that take `mutantHeardPanicGoesOn`.
  action mutantStepHeardPanicGoesOn: bool = any { start, mutantHeardPanicGoesOn }

  // fraktor-added: walks that take `mutantLetterErrorsShareDrop`.
  action mutantStepLetterErrorsShareDrop: bool = any { start, mutantLetterErrorsShareDrop }

  // fraktor-added: walks that take `mutantLetterPanicGoesOn`.
  action mutantStepLetterPanicGoesOn: bool = any { start, mutantLetterPanicGoesOn }

  // fraktor-added: walks that take `mutantPanicPassesForDrop`.
  action mutantStepPanicPassesForDrop: bool = any { start, mutantPanicPassesForDrop }

  // fraktor-added: walks that take `mutantLeavingErrorIsDecided`.
  action mutantStepLeavingErrorIsDecided: bool = any { start, mutantLeavingErrorIsDecided }

  // fraktor-added: walks that may take `mutantResumedEscapes` behind a failure.
  action mutantStepResumedEscapes: bool = any { start, failReceive, mutantResumedEscapes }

  // fraktor-added: walks that may take `mutantReplacedEscapes` behind a failure.
  action mutantStepReplacedEscapes: bool = any { start, failReceive, mutantReplacedEscapes }

  // fraktor-added: walks that may take `mutantFailedMessageStays` behind a failure.
  action mutantStepFailedMessageStays: bool = any { start, failReceive, mutantFailedMessageStays }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = and {
    contractKept,
    state.progress != Gone,
    state.progress == Unstarted implies state == initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:568-585
  run handledMessageDropsUnderCatcherTest = init
    .then(start)
    .then(handleOf(Told))
    .then(handleOf(Selected))
    .then(answer)
    .expect(state.handled == 2 and state.errors == 2 and state.source == Target)
    .expect(state.decisions == 0 and state.instances == 1 and state.answers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:587-601
  run identifierDropsUnderCatcherTest = init
    .then(start)
    .then(handleOf(Identified))
    .expect(state.errors == 1 and state.handled == 0 and state.source == Target)
    .expect(state.decisions == 0 and state.instances == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153
  run resumedActorDropsFailedMessageTest = init
    .then(start)
    .then(failWith(Returned))
    .expect(state.keepsFailed and state.dropped == 0)
    .then(answer)
    .expect(state.errors == 1 and state.answers == 1 and state.decisions == 1 and invariant)

  // fraktor-added: a second failure drops the message of the first one.
  run secondFailureDropsFirstMessageTest = init
    .then(start)
    .then(failWith(Panicked))
    .then(failWith(Returned))
    .expect(state.errors == 1 and state.keepsFailed and state.decisions == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
  run failureOfChildReplacesFailedMessageTest = init
    .then(start)
    .then(failWith(Returned))
    .then(failChild)
    .expect(state.errors == 1 and state.childDecisions == 1 and state.decisions == 1 and invariant)

  // fraktor-added: the selection of a timer goes as it fails the actor, and the next message finds nothing to drop.
  run timerSelectionDropsUnderCatcherTest = init
    .then(start)
    .then(failByTimer)
    .expect(state.errors == 1 and state.decisions == 1 and not(state.keepsFailed))
    .then(answer)
    .expect(state.errors == 1 and state.answers == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:136-153
  run resumedChildDropsErrorTest = init
    .then(start)
    .then(endErrorOf(ResumedChild))
    .then(endErrorOf(UncreatedChild))
    .expect(state.errors == 2 and state.source == Child and state.decisions == 2 and state.resumed == 2 and invariant)

  // fraktor-added: nobody decides on the error of a child that has asked for its stop, and the child still drops it.
  run leavingChildDropsErrorTest = init
    .then(start)
    .then(endErrorOf(LeavingChild))
    .expect(state.errors == 1 and state.source == Child and state.decisions == 0 and state.resumed == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
  run guardianDropsErrorTest = init
    .then(start)
    .then(endErrorOf(DecidingGuardian))
    .expect(state.errors == 1 and state.source == Guardian and state.decisions == 1)
    .then(endErrorOf(UnawareGuardian))
    .expect(state.errors == 2 and state.source == Guardian and state.decisions == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  run guardianDropsRestartErrorsTest = init
    .then(start)
    .then(failRestartsOf(StoppingGuardian, 1))
    .expect(state.errors == 2 and state.source == Guardian and state.decisions == 1)
    .then(failRestartsOf(StoppingGuardian, 2))
    .expect(state.errors == 5 and state.source == Guardian and state.decisions == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
  run parentDropsRestartErrorsTest = init
    .then(start)
    .then(failWith(Returned))
    .then(failRestartsOf(StoppingParent, 2))
    .expect(state.errors == 3 and state.source == Parent and state.keepsFailed)
    .then(failRestartsOf(StoppingParent, 1))
    .expect(state.errors == 5 and state.decisions == 3 and state.resumed == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  run stoppedParentDropsRestartErrorsTest = init
    .then(start)
    .then(failWith(Returned))
    .then(stopKeeperOf(1))
    .expect(state.errors == 2 and state.source == Keeper and state.keepsFailed)
    .then(stopKeeperOf(2))
    .expect(state.errors == 5 and state.decisions == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:737-740
  run restartedParentDropsRestartErrorsTest = init
    .then(start)
    .then(restartKeeperOf(1))
    .expect(state.errors == 2 and state.source == Keeper and state.decisions == 1)
    .then(restartKeeperOf(2))
    .expect(state.errors == 5 and state.decisions == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-114
  run restartedChildDropsErrorsTest = init
    .then(start)
    .then(recoverChildOf(0))
    .expect(state.errors == 1 and state.source == Child and state.resumed == 1)
    .then(recoverChildOf(1))
    .expect(state.errors == 3 and state.decisions == 2 and state.resumed == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:305-325
  run guardianDropsErrorAndCauseTest = init
    .then(start)
    .then(endNestedOf(GuardianDecides, false))
    .expect(state.errors == 2 and state.source == Guardian and state.decisions == 1 and state.logged == 0)
    .then(endNestedOf(RestartFails, true))
    .expect(state.errors == 6 and state.source == Guardian and state.decisions == 2 and state.logged == 2)
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  run endingParentDropsErrorAndCauseTest = init
    .then(start)
    .then(failWith(Returned))
    .then(endNestedOf(KeeperStops, true))
    .expect(state.errors == 2 and state.source == Keeper and state.logged == 1 and state.keepsFailed)
    .then(endNestedOf(KeeperRestarts, true))
    .expect(state.errors == 4 and state.source == Keeper and state.logged == 1 and state.decisions == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  run restartedChildDropsErrorAndCauseTest = init
    .then(start)
    .then(endNestedOf(ChildRecovers, true))
    .expect(state.errors == 2 and state.source == Child and state.resumed == 1 and state.logged == 1 and invariant)

  // fraktor-added: the subscriber goes on, and both panics stay inside the drop of the event.
  run subscriberDropsErrorAndCauseTest = init
    .then(start)
    .then(hearNestedOf(false))
    .expect(state.dropped == 2 and state.errors == 0 and state.hushed == 2 and state.source == Nobody)
    .expect(state.decisions == 1 and state.logged == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala:54-65
  // No supervisor decides, nobody hears of the panics, and the actor still keeps its failed message.
  run deadLetterDropsErrorAndCauseTest = init
    .then(start)
    .then(failWith(Returned))
    .then(buryNestedOf(FailedLetter, false))
    .then(buryNestedOf(RecreateLetter, true))
    .then(buryNestedOf(ResumeLetter, true))
    .expect(state.dropped == 6 and state.hushed == 6 and state.errors == 0 and state.source == Nobody)
    .expect(state.decisions == 1 and state.logged == 0 and state.keepsFailed and invariant)

  // fraktor-added: a cause may panic when the error above it does not. That is published for a handled message, and stays inside an event.
  run causeAlonePanicsTest = init
    .then(start)
    .then(handleOf(Caused))
    .expect(state.dropped == 1 and state.errors == 1 and state.hushed == 0 and state.source == Target)
    .expect(state.handled == 1 and state.decisions == 0 and invariant)
    .then(hearNestedOf(true))
    .expect(state.dropped == 2 and state.errors == 1 and state.hushed == 1 and state.source == Target)
    .expect(state.decisions == 1 and state.logged == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  run hookDropsErrorAndCauseTest = init
    .then(start)
    .then(failHookOf(PostStop))
    .expect(state.errors == 2 and state.source == Child and state.decisions == 0 and state.resumed == 0)
    .then(failHookOf(PreRestart))
    .expect(state.errors == 4 and state.decisions == 1 and state.resumed == 1 and state.logged == 2 and invariant)

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a handled message.
  run mutantHandledEscapesTest = init
    .then(start)
    .then(mutantHandledEscapes)
    .expect(not(everyPanicIsPublished(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through a selection.
  run mutantSelectedEscapesTest = init
    .then(start)
    .then(mutantSelectedEscapes)
    .expect(state.handled == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through an identifier.
  run mutantIdentifiedEscapesTest = init
    .then(start)
    .then(mutantIdentifiedEscapes)
    .expect(state.handled == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the selection of a timer.
  run mutantTimerSelectionEscapesTest = init
    .then(start)
    .then(mutantTimerSelectionEscapes)
    .expect(state.decisions == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the error of a resumed child.
  run mutantResumedErrorEscapesTest = init
    .then(start)
    .then(mutantResumedErrorEscapes)
    .expect(state.decisions == 1 and state.resumed == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the error of a failed start.
  run mutantUncreatedErrorEscapesTest = init
    .then(start)
    .then(mutantUncreatedErrorEscapes)
    .expect(state.decisions == 1 and state.resumed == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the error of a child that leaves.
  run mutantLeavingErrorEscapesTest = init
    .then(start)
    .then(mutantLeavingErrorEscapes)
    .expect(state.decisions == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the error that the guardian has decided on.
  run mutantDecidedErrorEscapesTest = init
    .then(start)
    .then(mutantDecidedErrorEscapes)
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the error of a child that the guardian no longer knows.
  run mutantUnawareErrorEscapesTest = init
    .then(start)
    .then(mutantUnawareErrorEscapes)
    .expect(state.decisions == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through the three errors that the guardian drops.
  run mutantRestartErrorsShareCatcherTest = init
    .then(start)
    .then(mutantRestartErrorsShareCatcher)
    .expect(state.dropped == 3 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through the errors that a parent keeps.
  run mutantReplacedErrorsShareCatcherTest = init
    .then(start)
    .then(mutantReplacedErrorsShareCatcher)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a supervisor that stops.
  run mutantStoppedErrorsShareCatcherTest = init
    .then(start)
    .then(mutantStoppedErrorsShareCatcher)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a supervisor that restarts.
  run mutantRestartedErrorsShareCatcherTest = init
    .then(start)
    .then(mutantRestartedErrorsShareCatcher)
    .expect(state.dropped == 3 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a restarted child.
  run mutantRecoveredErrorsShareCatcherTest = init
    .then(start)
    .then(mutantRecoveredErrorsShareCatcher)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through an error and the one below it.
  run mutantNestedErrorsShareCatcherTest = init
    .then(start)
    .then(mutantNestedErrorsShareCatcher)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a supervisor that stops with a logged error and the one below it.
  run mutantKeptNestedErrorsShareCatcherTest = init
    .then(start)
    .then(mutantKeptNestedErrorsShareCatcher)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a subscriber.
  run mutantHeardErrorsShareDropTest = init
    .then(start)
    .then(mutantHeardErrorsShareDrop)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyEventsHushPanics` alone, through a handled error.
  run mutantCauseIsHushedTest = init
    .then(start)
    .then(mutantCauseIsHushed)
    .expect(not(onlyEventsHushPanics(view(state))) and everyPanicIsPublished(view(state)))
    .expect(systemGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `onlyEventsHushPanics` alone, through an event.
  run mutantHeardPanicGoesOnTest = init
    .then(start)
    .then(mutantHeardPanicGoesOn)
    .expect(not(onlyEventsHushPanics(view(state))) and everyPanicIsPublished(view(state)))
    .expect(systemGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a dead letter.
  run mutantLetterErrorsShareDropTest = init
    .then(start)
    .then(mutantLetterErrorsShareDrop)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyEventsHushPanics` alone, through a dead letter.
  run mutantLetterPanicGoesOnTest = init
    .then(start)
    .then(mutantLetterPanicGoesOn)
    .expect(not(onlyEventsHushPanics(view(state))) and everyPanicIsPublished(view(state)))
    .expect(systemGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` and `systemGoesOn` through a last hook.
  run mutantHookErrorsEscapeTest = init
    .then(start)
    .then(mutantHookErrorsEscape)
    .expect(state.dropped == 2 and not(everyPanicIsPublished(view(state))))
    .expect(state.decisions == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyReceiveFailsTheActor` by a decision too many.
  run mutantDropFailsActorTest = init
    .then(start)
    .then(mutantDropFailsActor)
    .expect(not(onlyReceiveFailsTheActor(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `everyPanicIsPublished` alone.
  run mutantDropIsSilentTest = init
    .then(start)
    .then(mutantDropIsSilent)
    .expect(not(everyPanicIsPublished(view(state))) and systemGoesOn(view(state)) and not(invariant))

  // fraktor-added: negative control breaks `onlyReceiveFailsTheActor` by a decision that is missing.
  run mutantPanicPassesForDropTest = init
    .then(start)
    .then(mutantPanicPassesForDrop)
    .expect(not(onlyReceiveFailsTheActor(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyReceiveFailsTheActor` by a decision on a child that leaves.
  run mutantLeavingErrorIsDecidedTest = init
    .then(start)
    .then(mutantLeavingErrorIsDecided)
    .expect(not(onlyReceiveFailsTheActor(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the message of a resumed actor.
  run mutantResumedEscapesTest = init
    .then(start)
    .then(failWith(Returned))
    .then(mutantResumedEscapes)
    .expect(state.dropped == 1 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `systemGoesOn` through the failure of a child.
  run mutantReplacedEscapesTest = init
    .then(start)
    .then(failWith(Returned))
    .then(mutantReplacedEscapes)
    .expect(state.childDecisions == 0 and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control keeps the rules and leaves the model by an answer that drops nothing.
  run mutantFailedMessageStaysTest = init
    .then(start)
    .then(failWith(Returned))
    .then(mutantFailedMessageStays)
    .expect(state.keepsFailed and state.answers == 1 and state != behindAnswer(behindFailure(fresh)))
}
