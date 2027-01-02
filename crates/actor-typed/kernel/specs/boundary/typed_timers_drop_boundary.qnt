// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between what a typed actor does with its timers and the drops of the values that it
// keeps: the messages of its timers and of its receive timeout, and the inputs that wait in the
// supervisor of its behavior (#3906). The behavior cancels its timers or starts one again, and in the
// end its incarnation leaves everything behind.
//
// Pekko leaves the values to the garbage collector, which fails nobody. Rust drops them on the thread
// of the actor, and a `Drop` of the user may panic. Every value of this model does. A second panic
// during the unwind of the first one ends the process. So each value is dropped by itself, and its
// panic stays inside: it is no `Error`, no call fails for it, and no signal is lost. Only an input that
// goes to the dead letters is a message that the kernel discards, and the kernel publishes that panic.
//
// The behavior starts one key again while other code of the user may start that key as well: the drop
// of the old message, `cancel()` of the old task, or the scheduler as it takes the new one. The last
// start wins. `cancelTimer` and `cancelAll` take one pass (`TimerSchedulerImpl.scala:150-160`): they
// cancel the tasks that are there as they begin. A timer that starts meanwhile leaves its key as well,
// but its task is not cancelled, and the actor discards what it sends.
//
// A task that panics as it is cancelled stops `cancelAll` there: the tasks behind it are not
// cancelled, and every timer stays. A key does not start again behind such a task. At the end of an
// incarnation that failure takes the place of the last signal. The timers that the last signal starts,
// and those of a start whose answer is rejected, go with the actor, where nothing hears of a failure.
// A scheduler that takes no more timers fails the start of a key, which then names none.
//
// A timer that is due hands a clone of its message to the behavior, and lets go of the original (#4240).
// The clone arrives although the original panics in its drop. A `Clone` that panics fails the actor, as a
// panic of its behavior does, and its parent restarts it. The delivery then holds the last handle of the
// original, which is dropped while that panic unwinds, and its own panic stays inside.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:130-139, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:130-133, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-187, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:251-257, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:298-317, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:335-355, actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala:308-325
// Differences: a value may fail as it is dropped, which the garbage collector never does. A timer clones
// its message, which may fail, where Pekko hands over the one object.
module typed_timers_drop_rules {
  // fraktor-added: two values each, because a second panic during an unwind ends the process.
  pure val VALUES: int = 2

  // fraktor-added: where an incarnation keeps values. Its last signal starts the `LateTimers`, the `Replacement` is the first timer started again, the drop of its old message starts the `Nested` one, and `cancel()` or the scheduler starts the `Forgotten` one meanwhile.
  type Holder = Timers | LateTimers | ReceiveTimeout | Stash | Replacement | Nested | Forgotten

  // fraktor-added: a number of values for each place.
  type Counts = { timers: int, lateTimers: int, receiveTimeout: int, stash: int, replacement: int, nested: int, forgotten: int }

  // fraktor-added: how the incarnation ends. `Restart` comes from the parent, and `SupervisedRestart` from the supervisor of the behavior. The next three leave a backoff: by a stop, by a start that fails, and by a start whose first input stops the actor. The last two end a first start behind its timers: `FailedStart` fails, and its supervisor stops the actor, and `RejectedStart` gives no behavior to run, so that the actor is dropped while that panic unwinds.
  type Ending = Stop | Restart | SupervisedRestart | StopInBackoff | GiveUp | StopInReplay | FailedStart | RejectedStart

  // fraktor-added: whether the scheduler works, panics as it cancels a timer, or panics as it takes one more than `VALUES`.
  type Tasks = Cancellable | Stuck | Full

  // fraktor-added: how the last call of the behavior to its timers failed. No call fails for a drop.
  type Heard = Nothing | DropFailure | CancelFailure | ScheduleFailure

  // fraktor-added: what became of the timers when they were due: not yet, each clone arrived, or the clone of the first one panicked.
  type Delivery = NotDue | Delivered | CloneFailed

  // fraktor-added: what the actor shows outside.
  type Contract = {
    ending: Ending,
    tasks: Tasks,
    hasEnded: bool,
    given: Counts,
    active: int,
    cancelled: int,
    delivery: Delivery,
    received: int,
    dropped: Counts,
    heard: Heard,
    dropErrors: int,
    cancelErrors: int,
    lastSignals: int,
    parentTold: bool,
    watcherTold: bool,
    runsAgain: bool,
    othersRun: bool,
  }

  // fraktor-added: no value anywhere.
  pure val NONE: Counts = { timers: 0, lateTimers: 0, receiveTimeout: 0, stash: 0, replacement: 0, nested: 0, forgotten: 0 }

  // fraktor-added: the timers of a running incarnation that a key still names.
  pure def runningTimers(given: Counts, dropped: Counts): int =
    given.timers + given.replacement + given.nested - dropped.timers - dropped.replacement - dropped.nested

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  pure def firedTimers(delivery: Delivery): int = match delivery {
    | NotDue => 0
    | Delivered => VALUES
    | CloneFailed => 1
  }

  // fraktor-added: the timers that a key names until their cancel. A full scheduler took no replacement.
  pure def namedTimers(tasks: Tasks, given: Counts): int =
    given.timers + given.nested + given.lateTimers + (if (tasks == Full) 0 else given.replacement)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339
  pure def cancelReplacesSignal(ending: Ending, tasks: Tasks, given: Counts): bool =
    tasks == Stuck and given.timers > 0 and ending != RejectedStart

  // fraktor-added: a task fails to be cancelled, in front of the last signal or behind it.
  pure def cancelFails(tasks: Tasks, given: Counts): bool =
    tasks == Stuck and (given.timers > 0 or given.lateTimers > 0)

  // fraktor-added: the first start gave no behavior that runs.
  pure def neverRan(ending: Ending): bool = Set(FailedStart, RejectedStart).contains(ending)

  // fraktor-added: the next incarnation goes on in the same actor.
  pure def isRestart(ending: Ending): bool = Set(Restart, SupervisedRestart).contains(ending)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339
  pure def signalsOf(ending: Ending, tasks: Tasks, given: Counts): int =
    if (neverRan(ending) or cancelReplacesSignal(ending, tasks, given)) 0 else 1

  // fraktor-added: what an ended incarnation has to drop. A signal that did not arrive started no timer, and the context of a supervised restart goes on with its receive timeout (actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorContextAdapter.scala:126-135).
  pure def leftBehind(ending: Ending, tasks: Tasks, given: Counts): Counts = {
    ...given,
    lateTimers: if (cancelReplacesSignal(ending, tasks, given)) 0 else given.lateTimers,
    receiveTimeout: if (ending == SupervisedRestart) 0 else given.receiveTimeout,
  }

  // fraktor-added: every value is gone once.
  pure def nothingStaysBehind(c: Contract): bool =
    c.hasEnded implies c.dropped == leftBehind(c.ending, c.tasks, c.given)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  pure def cancelStopsAtFailure(c: Contract): bool = and {
    c.tasks == Stuck implies c.cancelled <= 1,
    c.hasEnded implies c.cancelled == (if (cancelFails(c.tasks, c.given)) 1 else namedTimers(c.tasks, c.given) - firedTimers(c.delivery)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-160
  pure def cancelTakesOnePass(c: Contract): bool = and {
    c.dropped.forgotten == c.given.forgotten,
    (c.tasks == Cancellable and not(c.hasEnded)) implies c.cancelled + firedTimers(c.delivery) == c.dropped.timers + c.dropped.replacement + c.dropped.nested,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  pure def refusedCancelKeepsTimers(c: Contract): bool =
    (c.tasks == Stuck and not(neverRan(c.ending))) implies and {
      c.active == c.given.timers,
      c.hasEnded or c.dropped.timers == 0,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-140
  pure def keyStartsAgain(c: Contract): bool =
    (c.tasks == Cancellable and c.active > 0) implies c.active == VALUES

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-140
  pure def keyNamesOneTimer(c: Contract): bool =
    not(c.hasEnded) implies runningTimers(c.given, c.dropped) == c.active

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  pure def deliveryArrives(c: Contract): bool = and {
    c.received == (if (c.delivery == Delivered) VALUES else 0),
    c.dropped.timers >= firedTimers(c.delivery),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:130-139
  pure def failedCloneFailsActor(c: Contract): bool =
    c.delivery == CloneFailed implies (c.hasEnded and c.ending == Restart)

  // fraktor-added: the garbage collector of Pekko fails nobody, so no drop does here. The kernel tells of each dead letter, as of every message that it discards.
  pure def noDropFails(c: Contract): bool = and {
    c.dropErrors == (if (c.hasEnded and c.ending == StopInReplay) c.given.stash else 0),
    c.heard != DropFailure,
  }

  // fraktor-added: the behavior hears of its scheduler, and the actor tells of a cancel that replaces its last signal.
  pure def schedulerIsHeard(c: Contract): bool = and {
    c.heard == CancelFailure implies c.tasks == Stuck,
    c.heard == ScheduleFailure implies c.tasks == Full,
    c.cancelErrors == (if (c.hasEnded and cancelReplacesSignal(c.ending, c.tasks, c.given)) 1 else 0),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339
  pure def onlyCancelReplacesSignal(c: Contract): bool =
    c.lastSignals == (if (c.hasEnded) signalsOf(c.ending, c.tasks, c.given) else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:258-266
  pure def stopIsTold(c: Contract): bool =
    (c.hasEnded and not(isRestart(c.ending))) implies (c.parentTold and c.watcherTold)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:396-423
  pure def nextIncarnationRuns(c: Contract): bool =
    (c.hasEnded and isRestart(c.ending)) implies (c.runsAgain and not(c.parentTold) and not(c.watcherTold))

  // fraktor-added: neither a call nor the end of an incarnation ends the process.
  pure def systemGoesOn(c: Contract): bool = c.othersRun

  // fraktor-added: all rules together.
  pure def contractHolds(c: Contract): bool = and {
    nothingStaysBehind(c),
    cancelStopsAtFailure(c),
    cancelTakesOnePass(c),
    refusedCancelKeepsTimers(c),
    keyStartsAgain(c),
    keyNamesOneTimer(c),
    deliveryArrives(c),
    failedCloneFailsActor(c),
    noDropFails(c),
    schedulerIsHeard(c),
    onlyCancelReplacesSignal(c),
    stopIsTold(c),
    nextIncarnationRuns(c),
    systemGoesOn(c),
  }
}

module typed_timers_drop_boundary {
  import typed_timers_drop_rules.*

  // fraktor-added: every place that a test gives values to by itself.
  pure val PLACES: Set[Holder] = Set(Timers, LateTimers, ReceiveTimeout, Stash)

  // fraktor-added: every way to end an incarnation that has started.
  pure val ENDINGS: Set[Ending] = Set(Stop, Restart, SupervisedRestart, StopInBackoff, GiveUp, StopInReplay)

  // fraktor-added: how far the first incarnation is.
  type Progress = Unstarted | Running | Ended

  // fraktor-added: the first incarnation, and what the system has shown of it. `active` is the number of timers that the behavior found active behind its last command.
  type State = {
    progress: Progress,
    ending: Ending,
    tasks: Tasks,
    given: Counts,
    active: int,
    cancelled: int,
    delivery: Delivery,
    received: int,
    dropped: Counts,
    heard: Heard,
    dropErrors: int,
    cancelErrors: int,
    lastSignals: int,
    parentTold: bool,
    watcherTold: bool,
    runsAgain: bool,
    othersRun: bool,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no actor yet.
  pure val initial: State = {
    progress: Unstarted,
    ending: Stop,
    tasks: Cancellable,
    given: NONE,
    active: 0,
    cancelled: 0,
    delivery: NotDue,
    received: 0,
    dropped: NONE,
    heard: Nothing,
    dropErrors: 0,
    cancelErrors: 0,
    lastSignals: 0,
    parentTold: false,
    watcherTold: false,
    runsAgain: false,
    othersRun: true,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    ending: s.ending,
    tasks: s.tasks,
    hasEnded: s.progress == Ended,
    given: s.given,
    active: s.active,
    cancelled: s.cancelled,
    delivery: s.delivery,
    received: s.received,
    dropped: s.dropped,
    heard: s.heard,
    dropErrors: s.dropErrors,
    cancelErrors: s.cancelErrors,
    lastSignals: s.lastSignals,
    parentTold: s.parentTold,
    watcherTold: s.watcherTold,
    runsAgain: s.runsAgain,
    othersRun: s.othersRun,
  }

  // fraktor-added: whether `holder` never had a value. A supervisor stashes only while a backoff runs, and a full scheduler takes no late timer.
  pure def isEmpty(s: State, holder: Holder): bool = match holder {
    | Timers => s.given.timers == 0
    | LateTimers => s.given.lateTimers == 0 and s.tasks != Full
    | ReceiveTimeout => s.given.receiveTimeout == 0
    | Stash => s.given.stash == 0 and Set(StopInBackoff, GiveUp, StopInReplay).contains(s.ending)
    | Replacement => false
    | Nested => false
    | Forgotten => false
  }

  // fraktor-added: the incarnation keeps values in `holder`. It has one receive timeout.
  pure def holding(s: State, holder: Holder): State = match holder {
    | Timers => { ...s, given: { ...s.given, timers: VALUES }, active: VALUES }
    | LateTimers => { ...s, given: { ...s.given, lateTimers: VALUES } }
    | ReceiveTimeout => { ...s, given: { ...s.given, receiveTimeout: 1 } }
    | Stash => { ...s, given: { ...s.given, stash: VALUES } }
    | Replacement => s
    | Nested => s
    | Forgotten => s
  }

  // fraktor-added: the timers that run, which a call or the end of the incarnation cancels.
  pure def running(s: State): int = runningTimers(s.given, s.dropped)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  pure def allCancelled(s: State): State =
    if (s.tasks == Stuck) { ...s, cancelled: 1, heard: CancelFailure }
    else {
      ...s,
      active: 0,
      cancelled: s.cancelled + running(s),
      dropped: { ...s.dropped, timers: s.given.timers, replacement: s.given.replacement, nested: s.given.nested, forgotten: s.given.forgotten },
      heard: Nothing,
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-140
  pure def startedAgain(s: State): State = {
    val called = { ...s, given: { ...s.given, replacement: 1 }, cancelled: if (s.tasks == Stuck) 1 else s.cancelled + 1 }
    match s.tasks {
      | Cancellable => { ...called, dropped: { ...s.dropped, timers: 1 }, heard: Nothing }
      | Stuck => { ...called, dropped: { ...s.dropped, replacement: 1 }, heard: CancelFailure }
      | Full => {
        ...called,
        active: s.active - 1,
        dropped: { ...s.dropped, timers: 1, replacement: 1 },
        heard: ScheduleFailure,
      }
    }
  }

  // fraktor-added: the drop of the old message starts the key once more, and that cancels and drops the replacement.
  pure def startedAgainInDrop(s: State): State = {
    ...s,
    given: { ...s.given, replacement: 1, nested: 1 },
    cancelled: s.cancelled + 2,
    dropped: { ...s.dropped, timers: 1, replacement: 1 },
    heard: Nothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-160
  pure def startedAgainMeanwhile(s: State): State = {
    ...s,
    given: { ...s.given, replacement: 1, forgotten: 1 },
    cancelled: s.cancelled + 1,
    dropped: { ...s.dropped, timers: 1, forgotten: 1 },
    heard: Nothing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339
  pure def ended(s: State): State = {
    ...s,
    progress: Ended,
    cancelled: if (cancelFails(s.tasks, s.given)) 1 else namedTimers(s.tasks, s.given) - firedTimers(s.delivery),
    dropped: leftBehind(s.ending, s.tasks, s.given),
    dropErrors: if (s.ending == StopInReplay) s.given.stash else 0,
    cancelErrors: if (cancelReplacesSignal(s.ending, s.tasks, s.given)) 1 else 0,
    lastSignals: signalsOf(s.ending, s.tasks, s.given),
    parentTold: not(isRestart(s.ending)),
    watcherTold: not(isRestart(s.ending)),
    runsAgain: isRestart(s.ending),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  pure def delivered(s: State): State =
    { ...s, active: 0, delivery: Delivered, received: VALUES, dropped: { ...s.dropped, timers: VALUES } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:130-139
  pure def cloneFailed(s: State): State = ended({ ...s, ending: Restart, delivery: CloneFailed })

  // fraktor-added: the first timers are as the behavior started them.
  pure def timersAreDue(s: State): bool = and {
    s.progress == Running,
    s.tasks == Cancellable,
    s.active == VALUES,
    s.given.replacement == 0,
    s.given.nested == 0,
    s.given.forgotten == 0,
  }

  // fraktor-added: the first start ends behind its timers and its receive timeout. No signal arrives.
  pure def startFailed(how: Ending, scheduler: Tasks): State =
    ended({ ...initial, ending: how, tasks: scheduler, given: { ...NONE, timers: VALUES, receiveTimeout: 1 } })

  // fraktor-added: the second timer panics while the first one unwinds, and the process ends.
  pure def abortedAtTimers(s: State): State =
    { ...s, progress: Ended, cancelled: 1, dropped: { ...s.dropped, timers: VALUES }, othersRun: false }

  // fraktor-added: the original panics in its drop while the panic of its clone unwinds, and the process ends.
  pure def abortedInDelivery(s: State): State =
    { ...s, progress: Ended, delivery: CloneFailed, dropped: { ...s.dropped, timers: 1 }, othersRun: false }

  // fraktor-added: the second stashed input panics while the first one unwinds, and the process ends.
  pure def abortedAtStash(s: State): State =
    { ...s, progress: Ended, lastSignals: 1, dropped: { ...s.dropped, stash: VALUES }, othersRun: false }

  // fraktor-added: the incarnation runs on this scheduler, ends like this, and keeps the values of `holder` alone.
  pure def runsWithOnly(s: State, ending: Ending, tasks: Tasks, holder: Holder): bool = and {
    s.progress == Running,
    s.ending == ending,
    s.tasks == tasks,
    s.given == holding(initial, holder).given,
  }

  // fraktor-added: no actor yet.
  action init: bool = state' = initial

  // fraktor-added: starts the actor.
  action startWith(ending: Ending, tasks: Tasks): bool = all {
    state.progress == Unstarted,
    state' = { ...initial, progress: Running, ending: ending, tasks: tasks },
  }

  // fraktor-added: starts the actor for any ending.
  action start: bool = {
    nondet ending = ENDINGS.oneOf()
    nondet tasks = Set(Cancellable).oneOf()
    startWith(ending, tasks)
  }

  // fraktor-added: starts the actor on a scheduler that fails. This is modelled for the two endings without a supervisor.
  action startBroken: bool = {
    nondet ending = Set(Stop, Restart).oneOf()
    nondet tasks = Set(Stuck, Full).oneOf()
    startWith(ending, tasks)
  }

  // fraktor-added: the first start gives no behavior that runs.
  action failStartWith(ending: Ending, tasks: Tasks): bool = all {
    state.progress == Unstarted,
    state' = startFailed(ending, tasks),
  }

  // fraktor-added: the first start fails, or its answer is rejected.
  action failStart: bool = {
    nondet ending = Set(FailedStart, RejectedStart).oneOf()
    nondet tasks = Set(Cancellable, Stuck).oneOf()
    failStartWith(ending, tasks)
  }

  // fraktor-added: the incarnation keeps values in `holder`.
  action holdIn(holder: Holder): bool = all {
    state.progress == Running,
    isEmpty(state, holder),
    state' = holding(state, holder),
  }

  // fraktor-added: the incarnation keeps values in any place that never had one.
  action hold: bool = {
    nondet holder = PLACES.oneOf()
    holdIn(holder)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  action cancelAll: bool = all {
    state.progress == Running,
    state.active > 0,
    state' = allCancelled(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  action cancelAllInCancel: bool = all {
    state.progress == Running,
    state.tasks == Cancellable,
    state.active > 0,
    state.given.nested == 0,
    state.given.forgotten == 0,
    state' = allCancelled({ ...state, given: { ...state.given, forgotten: 1 } }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-140
  action startAgain: bool = all {
    state.progress == Running,
    state.active > 0,
    state.given.replacement == 0,
    state.given.nested == 0,
    state' = startedAgain(state),
  }

  // fraktor-added: starts the first key again, and the drop of its old message does so once more.
  action startAgainInDrop: bool = all {
    state.progress == Running,
    state.tasks == Cancellable,
    state.active > 0,
    state.given.replacement == 0,
    state.given.nested == 0,
    state' = startedAgainInDrop(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-153
  action startAgainInCancel: bool = all {
    state.progress == Running,
    state.tasks == Cancellable,
    state.active > 0,
    state.given.replacement == 0,
    state.given.nested == 0,
    state' = startedAgainMeanwhile(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:136-137
  action startAgainInSchedule: bool = all {
    state.progress == Running,
    state.tasks == Cancellable,
    state.active > 0,
    state.given.replacement == 0,
    state.given.nested == 0,
    state' = startedAgainMeanwhile(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  action deliver: bool = all {
    timersAreDue(state),
    state' = delivered(state),
  }

  // fraktor-added: `Clone` of the first message panics while the delivery holds its last handle. The parent restarts the actor, however it was to end. This is not modelled for a next start that fails, nor for a stash, which fills only in a backoff.
  action deliverFailingClone: bool = all {
    timersAreDue(state),
    state.ending != GiveUp,
    state.given.stash == 0,
    state' = cloneFailed(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276
  action end: bool = all {
    state.progress == Running,
    state' = ended(state),
  }

  // fraktor-added: stutters behind the end.
  action rest: bool = all {
    state.progress == Ended,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    start,
    startBroken,
    failStart,
    hold,
    cancelAll,
    cancelAllInCancel,
    startAgain,
    startAgainInDrop,
    startAgainInCancel,
    startAgainInSchedule,
    deliver,
    deliverFailingClone,
    end,
    rest,
  }

  // fraktor-added: negative control, a stop drops its timers together, and the second panic ends the process (#3906).
  action mutantStopTimersAbort: bool = all {
    runsWithOnly(state, Stop, Cancellable, Timers),
    state' = abortedAtTimers(state),
  }

  // fraktor-added: negative control, a restart by the parent drops its timers together.
  action mutantRestartTimersAbort: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = abortedAtTimers(state),
  }

  // fraktor-added: negative control, the supervisor of the behavior drops its timers together.
  action mutantSupervisedTimersAbort: bool = all {
    runsWithOnly(state, SupervisedRestart, Cancellable, Timers),
    state' = abortedAtTimers(state),
  }

  // fraktor-added: negative control, a stop in a backoff drops the stash of the supervisor as one value.
  action mutantStopInBackoffStashAborts: bool = all {
    runsWithOnly(state, StopInBackoff, Cancellable, Stash),
    state' = abortedAtStash(state),
  }

  // fraktor-added: negative control, a supervisor that gives up drops its stash as one value.
  action mutantGiveUpStashAborts: bool = all {
    runsWithOnly(state, GiveUp, Cancellable, Stash),
    state' = abortedAtStash(state),
  }

  // fraktor-added: negative control, the first input that panics keeps the ones behind it from the dead letters.
  action mutantDeadLettersStopAtPanic: bool = all {
    runsWithOnly(state, StopInReplay, Cancellable, Stash),
    state' = { ...ended(state), dropErrors: 1 },
  }

  // fraktor-added: negative control, the timers behind one whose message panics are never cancelled.
  action mutantLaterTimersKeepRunning: bool = all {
    runsWithOnly(state, Stop, Cancellable, Timers),
    state' = { ...ended(state), cancelled: 1 },
  }

  // fraktor-added: negative control, the end of an incarnation publishes the panic of each message.
  action mutantDropIsAnError: bool = all {
    runsWithOnly(state, Stop, Cancellable, Timers),
    state' = { ...ended(state), dropErrors: VALUES },
  }

  // fraktor-added: negative control, a message that panics takes the place of the last signal.
  action mutantDropReplacesSignal: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = { ...ended(state), lastSignals: 0 },
  }

  // fraktor-added: negative control, the last signal arrives behind a task that could not be cancelled.
  action mutantSignalRunsBehindStuckTask: bool = all {
    runsWithOnly(state, Stop, Stuck, Timers),
    state' = { ...ended(state), lastSignals: 1 },
  }

  // fraktor-added: negative control, a stop goes on to the next task behind one that could not be cancelled.
  action mutantStopCancelsBehindStuckTask: bool = all {
    runsWithOnly(state, Stop, Stuck, Timers),
    state' = { ...ended(state), cancelled: VALUES },
  }

  // fraktor-added: negative control, the actor tells of a late timer that could not be cancelled.
  action mutantLateStuckTaskIsAnError: bool = all {
    runsWithOnly(state, Stop, Stuck, LateTimers),
    state' = { ...ended(state), cancelErrors: 1 },
  }

  // fraktor-added: negative control, the timers that the last signal starts outlive the incarnation.
  action mutantLateTimersStay: bool = all {
    runsWithOnly(state, Restart, Cancellable, LateTimers),
    state' = { ...ended(state), cancelled: 0, dropped: NONE },
  }

  // fraktor-added: negative control, a behavior that cancels all its timers drops them together.
  action mutantCancelAllAborts: bool = all {
    runsWithOnly(state, Stop, Cancellable, Timers),
    state' = abortedAtTimers(state),
  }

  // fraktor-added: negative control, a behavior that cancels all its timers gets the panic of a message.
  action mutantDropFailsCall: bool = all {
    runsWithOnly(state, Stop, Cancellable, Timers),
    state' = { ...allCancelled(state), heard: DropFailure },
  }

  // fraktor-added: negative control, `cancelAll` goes on to the next task behind one that could not be cancelled.
  action mutantCancelAllGoesOnBehindStuckTask: bool = all {
    runsWithOnly(state, Stop, Stuck, Timers),
    state' = { ...allCancelled(state), cancelled: VALUES },
  }

  // fraktor-added: negative control, `cancelAll` forgets the timers although a task could not be cancelled.
  action mutantRefusedCancelForgetsTimers: bool = all {
    runsWithOnly(state, Stop, Stuck, Timers),
    state' = { ...allCancelled(state), active: 0 },
  }

  // fraktor-added: negative control, `cancelAll` looks again and cancels the timer that a `cancel()` started, which Pekko does not (`TimerSchedulerImpl.scala:155-160`).
  action mutantCancelAllTakesSecondPass: bool = all {
    runsWithOnly(state, Stop, Cancellable, Timers),
    state' = { ...allCancelled({ ...state, given: { ...state.given, forgotten: 1 } }), cancelled: VALUES + 1 },
  }

  // fraktor-added: negative control, a key starts again behind a task that could not be cancelled.
  action mutantStartsAgainBehindStuckTask: bool = all {
    runsWithOnly(state, Restart, Stuck, Timers),
    state' = { ...startedAgain({ ...state, tasks: Cancellable }), tasks: Stuck },
  }

  // fraktor-added: negative control, a key does not start again behind an old message that panics.
  action mutantOldMessageStopsNewTimer: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = { ...startedAgain(state), active: 1 },
  }

  // fraktor-added: negative control, a key names a timer that the scheduler did not take.
  action mutantFullSchedulerLeavesTimer: bool = all {
    runsWithOnly(state, Restart, Full, Timers),
    state' = { ...startedAgain(state), active: VALUES },
  }

  // fraktor-added: negative control, the old message is dropped before the new timer is there, so the nested one stays beside it.
  action mutantNestedStartLeavesTwoTimers: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = { ...startedAgain(state), given: { ...state.given, replacement: 1, nested: 1 } },
  }

  // fraktor-added: negative control, a key looks again and cancels the timer that `cancel()` of its old task started, which Pekko does not (`TimerSchedulerImpl.scala:150-153`).
  action mutantStartAgainTakesSecondPass: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = { ...startedAgainMeanwhile(state), cancelled: 2 },
  }

  // fraktor-added: negative control, the original panics in its drop while the panic of its clone unwinds, and that ends the process (#4240).
  action mutantDeliveryAborts: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = abortedInDelivery(state),
  }

  // fraktor-added: negative control, the drop of the original fails the actor, and the clone never arrives (#4240).
  action mutantDropLosesDelivery: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = { ...cloneFailed(state), delivery: Delivered },
  }

  // fraktor-added: negative control, the actor publishes the panic of the original behind that of its clone.
  action mutantDeliveryDropIsAnError: bool = all {
    runsWithOnly(state, Restart, Cancellable, Timers),
    state' = { ...cloneFailed(state), dropErrors: 1 },
  }

  // fraktor-added: negative control, a task that panics while the panic of a rejected start unwinds ends the process.
  action mutantRejectedStartAborts: bool = all {
    state.progress == Unstarted,
    state' = { ...startFailed(RejectedStart, Stuck), dropped: NONE, parentTold: false, watcherTold: false, othersRun: false },
  }

  // fraktor-added: the walk that takes `mutantRejectedStartAborts`.
  action mutantStepRejectedStartAborts: bool = any { mutantRejectedStartAborts, rest }

  // fraktor-added: starts the actor for one ending, as `start` does.
  action startFor(only: Ending, scheduler: Tasks): bool = {
    nondet ending = Set(only).oneOf()
    nondet tasks = Set(scheduler).oneOf()
    startWith(ending, tasks)
  }

  // fraktor-added: the incarnation keeps values in one place, as after `hold`.
  action holdOnly(only: Holder): bool = {
    nondet holder = Set(only).oneOf()
    holdIn(holder)
  }

  // fraktor-added: the walk that takes `mutantStopTimersAbort`.
  action mutantStepStopTimersAbort: bool = any { startFor(Stop, Cancellable), holdOnly(Timers), mutantStopTimersAbort }

  // fraktor-added: the walk that takes `mutantRestartTimersAbort`.
  action mutantStepRestartTimersAbort: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantRestartTimersAbort }

  // fraktor-added: the walk that takes `mutantSupervisedTimersAbort`.
  action mutantStepSupervisedTimersAbort: bool = any { startFor(SupervisedRestart, Cancellable), holdOnly(Timers), mutantSupervisedTimersAbort }

  // fraktor-added: the walk that takes `mutantStopInBackoffStashAborts`.
  action mutantStepStopInBackoffStashAborts: bool = any { startFor(StopInBackoff, Cancellable), holdOnly(Stash), mutantStopInBackoffStashAborts }

  // fraktor-added: the walk that takes `mutantGiveUpStashAborts`.
  action mutantStepGiveUpStashAborts: bool = any { startFor(GiveUp, Cancellable), holdOnly(Stash), mutantGiveUpStashAborts }

  // fraktor-added: the walk that takes `mutantDeadLettersStopAtPanic`.
  action mutantStepDeadLettersStopAtPanic: bool = any { startFor(StopInReplay, Cancellable), holdOnly(Stash), mutantDeadLettersStopAtPanic }

  // fraktor-added: the walk that takes `mutantLaterTimersKeepRunning`.
  action mutantStepLaterTimersKeepRunning: bool = any { startFor(Stop, Cancellable), holdOnly(Timers), mutantLaterTimersKeepRunning }

  // fraktor-added: the walk that takes `mutantDropIsAnError`.
  action mutantStepDropIsAnError: bool = any { startFor(Stop, Cancellable), holdOnly(Timers), mutantDropIsAnError }

  // fraktor-added: the walk that takes `mutantDropReplacesSignal`.
  action mutantStepDropReplacesSignal: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantDropReplacesSignal }

  // fraktor-added: the walk that takes `mutantSignalRunsBehindStuckTask`.
  action mutantStepSignalRunsBehindStuckTask: bool = any { startFor(Stop, Stuck), holdOnly(Timers), mutantSignalRunsBehindStuckTask }

  // fraktor-added: the walk that takes `mutantStopCancelsBehindStuckTask`.
  action mutantStepStopCancelsBehindStuckTask: bool = any { startFor(Stop, Stuck), holdOnly(Timers), mutantStopCancelsBehindStuckTask }

  // fraktor-added: the walk that takes `mutantLateStuckTaskIsAnError`.
  action mutantStepLateStuckTaskIsAnError: bool = any { startFor(Stop, Stuck), holdOnly(LateTimers), mutantLateStuckTaskIsAnError }

  // fraktor-added: the walk that takes `mutantLateTimersStay`.
  action mutantStepLateTimersStay: bool = any { startFor(Restart, Cancellable), holdOnly(LateTimers), mutantLateTimersStay }

  // fraktor-added: the walk that takes `mutantCancelAllAborts`.
  action mutantStepCancelAllAborts: bool = any { startFor(Stop, Cancellable), holdOnly(Timers), mutantCancelAllAborts }

  // fraktor-added: the walk that takes `mutantDropFailsCall`.
  action mutantStepDropFailsCall: bool = any { startFor(Stop, Cancellable), holdOnly(Timers), mutantDropFailsCall }

  // fraktor-added: the walk that takes `mutantCancelAllGoesOnBehindStuckTask`.
  action mutantStepCancelAllGoesOnBehindStuckTask: bool = any { startFor(Stop, Stuck), holdOnly(Timers), mutantCancelAllGoesOnBehindStuckTask }

  // fraktor-added: the walk that takes `mutantRefusedCancelForgetsTimers`.
  action mutantStepRefusedCancelForgetsTimers: bool = any { startFor(Stop, Stuck), holdOnly(Timers), mutantRefusedCancelForgetsTimers }

  // fraktor-added: the walk that takes `mutantCancelAllTakesSecondPass`.
  action mutantStepCancelAllTakesSecondPass: bool = any { startFor(Stop, Cancellable), holdOnly(Timers), mutantCancelAllTakesSecondPass }

  // fraktor-added: the walk that takes `mutantStartsAgainBehindStuckTask`.
  action mutantStepStartsAgainBehindStuckTask: bool = any { startFor(Restart, Stuck), holdOnly(Timers), mutantStartsAgainBehindStuckTask }

  // fraktor-added: the walk that takes `mutantOldMessageStopsNewTimer`.
  action mutantStepOldMessageStopsNewTimer: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantOldMessageStopsNewTimer }

  // fraktor-added: the walk that takes `mutantFullSchedulerLeavesTimer`.
  action mutantStepFullSchedulerLeavesTimer: bool = any { startFor(Restart, Full), holdOnly(Timers), mutantFullSchedulerLeavesTimer }

  // fraktor-added: the walk that takes `mutantNestedStartLeavesTwoTimers`.
  action mutantStepNestedStartLeavesTwoTimers: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantNestedStartLeavesTwoTimers }

  // fraktor-added: the walk that takes `mutantStartAgainTakesSecondPass`.
  action mutantStepStartAgainTakesSecondPass: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantStartAgainTakesSecondPass }

  // fraktor-added: the walk that takes `mutantDeliveryAborts`.
  action mutantStepDeliveryAborts: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantDeliveryAborts }

  // fraktor-added: the walk that takes `mutantDropLosesDelivery`.
  action mutantStepDropLosesDelivery: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantDropLosesDelivery }

  // fraktor-added: the walk that takes `mutantDeliveryDropIsAnError`.
  action mutantStepDeliveryDropIsAnError: bool = any { startFor(Restart, Cancellable), holdOnly(Timers), mutantDeliveryDropIsAnError }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractKept

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339
  run stopDropsEachTimerByItselfTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(holdIn(LateTimers))
    .then(end)
    .expect(state.cancelled == 2 * VALUES and state.lastSignals == 1 and state.dropErrors == 0)
    .expect(state.parentTold and state.watcherTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339
  run restartDropsEachTimerByItselfTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(holdIn(ReceiveTimeout))
    .then(end)
    .expect(state.cancelled == VALUES and state.dropped == { ...NONE, timers: VALUES, receiveTimeout: 1 })
    .expect(state.runsAgain and state.lastSignals == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:335-355
  run supervisedRestartKeepsReceiveTimeoutTest = init
    .then(startWith(SupervisedRestart, Cancellable))
    .then(holdIn(Timers))
    .then(holdIn(LateTimers))
    .then(holdIn(ReceiveTimeout))
    .then(end)
    .expect(state.cancelled == 2 * VALUES and state.dropped.receiveTimeout == 0 and state.runsAgain and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:298-317
  run giveUpDropsEachStashedInputByItselfTest = init
    .then(startWith(GiveUp, Cancellable))
    .then(holdIn(Stash))
    .then(end)
    .expect(state.dropped.stash == VALUES and state.dropErrors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/StashBufferImpl.scala:251-257
  run stopInReplaySendsRestToDeadLettersTest = init
    .then(startWith(StopInReplay, Cancellable))
    .then(holdIn(Stash))
    .then(end)
    .expect(state.dropped.stash == VALUES and state.dropErrors == VALUES and state.lastSignals == 1)
    .expect(state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/adapter/PropsAdapter.scala:34
  run failedStartEndsItsTimersInPostStopTest = init
    .then(failStartWith(FailedStart, Stuck))
    .expect(state.dropped == { ...NONE, timers: VALUES, receiveTimeout: 1 } and state.lastSignals == 0)
    .expect(state.cancelled == 1 and state.cancelErrors == 1 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:661-702
  run rejectedStartEndsItsTimersWithTheActorTest = init
    .then(failStartWith(RejectedStart, Stuck))
    .expect(state.dropped == { ...NONE, timers: VALUES, receiveTimeout: 1 } and state.lastSignals == 0)
    .expect(state.cancelled == 1 and state.cancelErrors == 0 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:313-339
  run stuckTaskReplacesLastSignalTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(holdIn(LateTimers))
    .then(end)
    .expect(state.cancelled == 1 and state.cancelErrors == 1 and state.lastSignals == 0)
    .expect(state.dropped == { ...NONE, timers: VALUES } and state.parentTold and invariant)

  // fraktor-added: the last signal is over, so nothing hears of the failure.
  run stuckLateTaskStaysInsideTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(LateTimers))
    .then(end)
    .expect(state.cancelled == 1 and state.cancelErrors == 0 and state.lastSignals == 1)
    .expect(state.dropped.lateTimers == VALUES and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  run behaviorCancelsAllTimersTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(cancelAll)
    .expect(state.active == 0 and state.cancelled == VALUES and state.dropped.timers == VALUES)
    .expect(state.heard == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  run cancelAllTakesOnePassTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(cancelAllInCancel)
    .expect(state.active == 0 and state.cancelled == VALUES and state.dropped.forgotten == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:155-160
  run refusedCancelAllKeepsTimersTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(cancelAll)
    .expect(state.active == VALUES and state.cancelled == 1 and state.dropped == NONE)
    .expect(state.heard == CancelFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-140
  run keyStartsAgainBehindOldMessageTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(startAgain)
    .then(end)
    .expect(state.cancelled == VALUES + 1 and state.dropped == { ...NONE, timers: VALUES, replacement: 1 })
    .expect(state.active == VALUES and state.heard == Nothing and invariant)

  // fraktor-added: the last start of a key wins, and the key names no other timer.
  run keyStartsAgainInDropOfOldMessageTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(startAgainInDrop)
    .expect(state.active == VALUES and state.cancelled == 2 and state.dropped == { ...NONE, timers: 1, replacement: 1 })
    .expect(state.heard == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-153
  run keyStartsAgainInCancelOfOldTaskTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(startAgainInCancel)
    .expect(state.active == VALUES and state.cancelled == 1 and state.dropped == { ...NONE, timers: 1, forgotten: 1 })
    .expect(state.heard == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:136-137
  run keyStartsAgainInSchedulerTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(startAgainInSchedule)
    .then(end)
    .expect(state.cancelled == VALUES + 1 and state.dropped == { ...NONE, timers: VALUES, replacement: 1, forgotten: 1 })
    .expect(state.heard == Nothing and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-153
  run refusedCancelKeepsOldTimerTest = init
    .then(startWith(Restart, Stuck))
    .then(holdIn(Timers))
    .then(startAgain)
    .expect(state.active == VALUES and state.cancelled == 1 and state.dropped == { ...NONE, replacement: 1 })
    .expect(state.heard == CancelFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:111-140
  run fullSchedulerLeavesNoTimerTest = init
    .then(startWith(Restart, Full))
    .then(holdIn(Timers))
    .then(startAgain)
    .expect(state.active == 1 and state.cancelled == 1 and state.dropped == { ...NONE, timers: 1, replacement: 1 })
    .expect(state.heard == ScheduleFailure and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  run cloneArrivesBehindOriginalTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(deliver)
    .expect(state.received == VALUES and state.dropped.timers == VALUES and state.active == 0 and invariant)
    .then(end)
    .expect(state.cancelled == 0 and state.lastSignals == 1 and state.parentTold and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:130-139
  run failedCloneRestartsActorTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(holdIn(LateTimers))
    .then(deliverFailingClone)
    .expect(state.received == 0 and state.dropped == { ...NONE, timers: VALUES, lateTimers: VALUES })
    .expect(state.cancelled == 2 * VALUES - 1 and state.dropErrors == 0 and state.runsAgain and invariant)

  // fraktor-added: negative control breaks `stopIsTold` and `systemGoesOn`.
  run mutantStopTimersAbortTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantStopTimersAbort)
    .expect(not(stopIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` and `systemGoesOn`.
  run mutantRestartTimersAbortTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantRestartTimersAbort)
    .expect(not(nextIncarnationRuns(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nextIncarnationRuns` and `systemGoesOn`.
  run mutantSupervisedTimersAbortTest = init
    .then(startWith(SupervisedRestart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantSupervisedTimersAbort)
    .expect(not(nextIncarnationRuns(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `stopIsTold` and `systemGoesOn`.
  run mutantStopInBackoffStashAbortsTest = init
    .then(startWith(StopInBackoff, Cancellable))
    .then(holdIn(Stash))
    .then(mutantStopInBackoffStashAborts)
    .expect(not(stopIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `stopIsTold` and `systemGoesOn`.
  run mutantGiveUpStashAbortsTest = init
    .then(startWith(GiveUp, Cancellable))
    .then(holdIn(Stash))
    .then(mutantGiveUpStashAborts)
    .expect(not(stopIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noDropFails`.
  run mutantDeadLettersStopAtPanicTest = init
    .then(startWith(StopInReplay, Cancellable))
    .then(holdIn(Stash))
    .then(mutantDeadLettersStopAtPanic)
    .expect(not(noDropFails(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `cancelStopsAtFailure`.
  run mutantLaterTimersKeepRunningTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantLaterTimersKeepRunning)
    .expect(not(cancelStopsAtFailure(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noDropFails`.
  run mutantDropIsAnErrorTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantDropIsAnError)
    .expect(not(noDropFails(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyCancelReplacesSignal`.
  run mutantDropReplacesSignalTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantDropReplacesSignal)
    .expect(not(onlyCancelReplacesSignal(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `onlyCancelReplacesSignal`.
  run mutantSignalRunsBehindStuckTaskTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(mutantSignalRunsBehindStuckTask)
    .expect(not(onlyCancelReplacesSignal(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `cancelStopsAtFailure`.
  run mutantStopCancelsBehindStuckTaskTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(mutantStopCancelsBehindStuckTask)
    .expect(not(cancelStopsAtFailure(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `schedulerIsHeard`.
  run mutantLateStuckTaskIsAnErrorTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(LateTimers))
    .then(mutantLateStuckTaskIsAnError)
    .expect(not(schedulerIsHeard(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind` and `cancelStopsAtFailure`.
  run mutantLateTimersStayTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(LateTimers))
    .then(mutantLateTimersStay)
    .expect(not(nothingStaysBehind(view(state))) and not(cancelStopsAtFailure(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `stopIsTold` and `systemGoesOn`.
  run mutantCancelAllAbortsTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantCancelAllAborts)
    .expect(not(stopIsTold(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noDropFails`.
  run mutantDropFailsCallTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantDropFailsCall)
    .expect(not(noDropFails(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `cancelStopsAtFailure`.
  run mutantCancelAllGoesOnBehindStuckTaskTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(mutantCancelAllGoesOnBehindStuckTask)
    .expect(not(cancelStopsAtFailure(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `refusedCancelKeepsTimers`.
  run mutantRefusedCancelForgetsTimersTest = init
    .then(startWith(Stop, Stuck))
    .then(holdIn(Timers))
    .then(mutantRefusedCancelForgetsTimers)
    .expect(not(refusedCancelKeepsTimers(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `cancelTakesOnePass`.
  run mutantCancelAllTakesSecondPassTest = init
    .then(startWith(Stop, Cancellable))
    .then(holdIn(Timers))
    .then(mutantCancelAllTakesSecondPass)
    .expect(not(cancelTakesOnePass(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `refusedCancelKeepsTimers`.
  run mutantStartsAgainBehindStuckTaskTest = init
    .then(startWith(Restart, Stuck))
    .then(holdIn(Timers))
    .then(mutantStartsAgainBehindStuckTask)
    .expect(not(refusedCancelKeepsTimers(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `keyStartsAgain`.
  run mutantOldMessageStopsNewTimerTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantOldMessageStopsNewTimer)
    .expect(not(keyStartsAgain(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `keyNamesOneTimer`.
  run mutantFullSchedulerLeavesTimerTest = init
    .then(startWith(Restart, Full))
    .then(holdIn(Timers))
    .then(mutantFullSchedulerLeavesTimer)
    .expect(not(keyNamesOneTimer(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `keyNamesOneTimer`.
  run mutantNestedStartLeavesTwoTimersTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantNestedStartLeavesTwoTimers)
    .expect(not(keyNamesOneTimer(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `cancelTakesOnePass`.
  run mutantStartAgainTakesSecondPassTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantStartAgainTakesSecondPass)
    .expect(not(cancelTakesOnePass(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`, `nextIncarnationRuns` and `systemGoesOn`.
  run mutantDeliveryAbortsTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantDeliveryAborts)
    .expect(not(nextIncarnationRuns(view(state))) and not(systemGoesOn(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `deliveryArrives`.
  run mutantDropLosesDeliveryTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantDropLosesDelivery)
    .expect(not(deliveryArrives(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `noDropFails`.
  run mutantDeliveryDropIsAnErrorTest = init
    .then(startWith(Restart, Cancellable))
    .then(holdIn(Timers))
    .then(mutantDeliveryDropIsAnError)
    .expect(not(noDropFails(view(state))) and not(invariant))

  // fraktor-added: negative control breaks `nothingStaysBehind`, `stopIsTold` and `systemGoesOn`.
  run mutantRejectedStartAbortsTest = init
    .then(mutantRejectedStartAborts)
    .expect(not(nothingStaysBehind(view(state))) and not(stopIsTold(view(state))) and not(invariant))
    .expect(not(systemGoesOn(view(state))))
}
