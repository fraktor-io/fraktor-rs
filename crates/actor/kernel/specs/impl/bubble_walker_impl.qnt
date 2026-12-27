// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// How the parent of `/`, the bubble walker, decides whether the termination of a system
// completes, and when the system closes (#2688). What a user sees of the end is in
// `crates/actor/bundle/specs/interface/system_termination_contract.qnt`.
//
// Pekko v2.0.0, `theOneWhoWalksTheBubblesOfSpaceTime` (`ActorRefProvider.scala:455-494`):
//
// - `/` tells its parent that it has failed (`dungeon/FaultHandling.scala:227-232`) or
//   ended (`:258-260`). The walker is that parent (`ActorRefProvider.scala:551`).
// - The first of the two decides. The walker ignores whatever comes after it (`:462`,
//   `:483`), so a `/` that has failed stays failed when it ends.
// - The walker logs a failure, breaks `causeOfTermination` and stops `/` (`:485-488`). The
//   end keeps that promise, and completes `terminationPromise` with it (`:464-468`,
//   `:490`). Nothing completes `terminationPromise` after a failure. So `whenTerminated`
//   stays open, and no termination callback runs (`ActorSystem.scala:1335-1364`). One of
//   them stops the scheduler (`:1093`), which goes on then, and so do the dispatchers.
// - While it walks, the walker takes `Supervise` without a word, and logs every other
//   message (`ActorRefProvider.scala:476-493`).
// - A `/` that stops is suspended (`dungeon/FaultHandling.scala:200-203`), and takes no
//   `Kill` any more.
// - The end of `/` hands the callbacks to the default dispatcher as a task, and only that
//   task completes `whenTerminated` (`ActorSystem.scala:1031-1033`, `:1335-1342`). An
//   executor that refuses it twice makes `executeTask` throw (`Dispatcher.scala:103-118`).
//   Then no callback runs, and `whenTerminated` stays open.
//
// Deliberate differences:
//
// - The walker changes its state before it logs a failure. In Pekko the log goes to
//   mailboxes. Here a subscriber may run inside the publication, and fail `/` again.
// - The system closes when its termination completes: it releases its tables, its
//   scheduler and its pools. In Pekko they live as long as the process after a failure of
//   `/`. A value in Rust frees what it owns. So a system whose `/` has failed closes once
//   its last handle is dropped and nothing below `/` is left. Its callbacks are dropped
//   without running, and `whenTerminated` stays open.
// - A panic that leaves the system closes it by force, and so does the drop of a system
//   whose callbacks were refused. That ends `/` too, and drops the callbacks. It completes
//   `whenTerminated` unless `/` has failed or the callbacks were refused.
// - `/` has no mailbox (#2446). Its failure and its end are calls of the thread that
//   comes to them.
//
// The model has at most one actor, which is below `/system`. How the stop of a guardian
// comes to the end of `/` is in `guardian_stop.qnt`, and who drives the end when two
// threads come to it is in `termination_drive_handoff.qnt`.
module bubble_walker {
  import system_message_types.* from "./mailbox_scheduling_impl"
  import bubble_walker_rules as contract from "../interface/system_termination_contract"

  // `causeOfTermination`: open, kept, or broken.
  type Walker = Walking | RootEnded | RootFailed
  type Action = Ignore | CompleteTermination | StopRoot | ReportUnexpected
  // What has become of the termination callback.
  type Callback = Kept | Ran | Dropped

  type State = {
    walker: Walker,
    // The actor below `/system` runs. `/` ends after it.
    isBusy: bool,
    // Somebody has asked for the end of the system.
    isAsked: bool,
    // `/` stops, or has ended.
    rootStops: bool,
    // The last handle of the system is dropped.
    isAbandoned: bool,
    // A panic has closed the system.
    isForced: bool,
    // The default dispatcher refuses its tasks from now on.
    refuses: bool,
    // It has refused the task that runs the callbacks.
    isRefused: bool,
    // The system has released what it had.
    isClosed: bool,
    // `whenTerminated` is complete.
    isComplete: bool,
    callback: Callback,
    // How often the walker has logged a failure of `/`, and a message that it does not
    // expect.
    failures: int,
    unexpected: int,
  }

  var now: State
  var seen: contract::Contract

  pure def track(c: contract::Contract, s: State): contract::Contract =
    contract::observe(
      c,
      s.walker == RootFailed,
      s.walker == RootEnded,
      s.isClosed,
      s.isComplete,
      s.isForced,
      s.isRefused,
      s.callback == Ran,
      s.callback == Dropped,
    )

  // What the walker does about a system message. `/` sends it `Failed` and
  // `DeathWatchNotification`.
  pure def receive(walker: Walker, kind: SysMsg): { walker: Walker, does: Action } =
    if (walker != Walking) { walker: walker, does: Ignore }
    else match kind {
      | Failed => { walker: RootFailed, does: StopRoot }
      | DeathWatchNotification => { walker: RootEnded, does: CompleteTermination }
      | Supervise => { walker: walker, does: Ignore }
      | Create => { walker: walker, does: ReportUnexpected }
      | Suspend => { walker: walker, does: ReportUnexpected }
      | Resume => { walker: walker, does: ReportUnexpected }
      | Recreate => { walker: walker, does: ReportUnexpected }
      | Terminate => { walker: walker, does: ReportUnexpected }
      | Watch => { walker: walker, does: ReportUnexpected }
      | Unwatch => { walker: walker, does: ReportUnexpected }
    }

  // The system closes, and drops its callbacks or runs them. The termination completes
  // unless `/` has failed or the callbacks were refused.
  pure def close(s: State, runsCallbacks: bool): State = {
    ...s,
    isBusy: false,
    rootStops: true,
    isClosed: true,
    isComplete: s.walker == RootEnded and not(s.isRefused),
    callback: if (runsCallbacks) Ran else Dropped,
  }

  // The end goes on as far as it can. `/` ends once nothing is left below it, and tells
  // the walker. Nothing goes on after the callbacks were refused.
  pure def settle(s: State): State =
    if (s.isClosed or s.isRefused or s.isBusy or not(s.isAsked or s.rootStops)) s
    else {
      val answer = receive(s.walker, DeathWatchNotification)
      val ended = { ...s, walker: answer.walker, rootStops: true }
      if (answer.does == CompleteTermination and s.refuses)
        { ...ended, isRefused: true, callback: Dropped }
      else if (answer.does == CompleteTermination) close(ended, true)
      else if (s.isAbandoned) close(ended, false)
      else ended
    }

  action initWith(isBusy: bool): bool = all {
    now' = {
      walker: Walking,
      isBusy: isBusy,
      isAsked: false,
      rootStops: false,
      isAbandoned: false,
      isForced: false,
      refuses: false,
      isRefused: false,
      isClosed: false,
      isComplete: false,
      callback: Kept,
      failures: 0,
      unexpected: 0,
    },
    seen' = contract::fresh,
  }

  action init = {
    nondet hasActor = Set(true, false).oneOf()
    initWith(hasActor)
  }

  // `/` fails: a `Kill`, or a failure below it that its strategy escalates.
  action failRoot = {
    val answer = receive(now.walker, Failed)
    val failed = { ...now, walker: answer.walker, rootStops: true, failures: now.failures + 1 }
    val after = if (now.rootStops or answer.does != StopRoot) now else settle(failed)
    all { now' = after, seen' = track(seen, after) }
  }

  // `/` is stopped without a failure, as a `PoisonPill` does.
  action stopRoot = {
    val after = settle({ ...now, rootStops: true })
    all { now' = after, seen' = track(seen, after) }
  }

  action askForTheEnd = {
    val after = settle({ ...now, isAsked: true })
    all { now' = after, seen' = track(seen, after) }
  }

  // The actor stops. It has been asked to, or it stops itself.
  action endActor = all {
    now.isBusy,
    val after = settle({ ...now, isBusy: false })
    all { now' = after, seen' = track(seen, after) },
  }

  // The default dispatcher starts to refuse its tasks. `/user` has ended by then, so the
  // callbacks are the only task that still comes to it.
  action refuseTasks = all {
    now.isBusy and (now.isAsked or now.rootStops) and not(now.refuses),
    val after = { ...now, refuses: true }
    all { now' = after, seen' = track(seen, after) },
  }

  // The last handle of the system is dropped, which also asks for the end.
  action abandon = {
    val after = settle({ ...now, isAsked: true, isAbandoned: true })
    all { now' = after, seen' = track(seen, after) }
  }

  action closeByForce = {
    val after =
      if (now.isClosed) now
      else close({ ...now, isForced: true, walker: receive(now.walker, DeathWatchNotification).walker }, false)
    all { now' = after, seen' = track(seen, after) }
  }

  action sendToTheWalker(kind: SysMsg): bool = {
    val answer = receive(now.walker, kind)
    val isLogged = answer.does == ReportUnexpected
    all {
      now' = { ...now, walker: answer.walker, unexpected: now.unexpected + (if (isLogged) 1 else 0) },
      seen' = seen,
    }
  }

  // Somebody sends the walker a system message that `/` never sends it.
  action sendSystemMessage = {
    nondet kind = Set(Create, Suspend, Resume, Recreate, Terminate, Supervise, Watch, Unwatch).oneOf()
    sendToTheWalker(kind)
  }

  // Somebody sends it an ordinary message.
  action tellMessage = all {
    now' = { ...now, unexpected: now.unexpected + (if (now.walker == Walking) 1 else 0) },
    seen' = seen,
  }

  action step = any {
    failRoot,
    stopRoot,
    askForTheEnd,
    endActor,
    refuseTasks,
    abandon,
    closeByForce,
    sendSystemMessage,
    tellMessage,
  }

  val completesWithTheEndOfTheRoot =
    now.isComplete == (now.isClosed and now.walker == RootEnded and not(now.isRefused))

  val closesAfterTheDecision = now.isClosed implies now.walker != Walking

  val callbackRunsOnlyBeforeTheCompletion = and {
    now.callback == Ran implies now.isComplete and not(now.isForced),
    (now.callback == Kept) == not(now.isClosed or now.isRefused),
  }

  // A `/` that has failed keeps the system open for whoever still has it.
  val failedSystemStaysOpen =
    now.walker == RootFailed and now.isClosed implies now.isAbandoned or now.isForced

  // The system does not wait for another call once nothing is left below `/`.
  val endsAtLast = (now.isAsked or now.rootStops) and not(now.isBusy) implies
    now.isClosed or now.isRefused or (now.walker == RootFailed and not(now.isAbandoned))

  val failureIsLoggedOnce = now.failures == (if (now.walker == RootFailed) 1 else 0)

  invariant contractKept = contract::contractHolds(seen)

  val invariant = and {
    contractKept,
    completesWithTheEndOfTheRoot,
    closesAfterTheDecision,
    callbackRunsOnlyBeforeTheCompletion,
    failedSystemStaysOpen,
    endsAtLast,
    failureIsLoggedOnce,
  }

  run endOfTheRootCompletesTheTerminationTest = initWith(true)
    .then(askForTheEnd)
    .expect(now.walker == Walking and not(now.isClosed))
    .then(endActor)
    .expect(now.walker == RootEnded and now.isComplete and now.callback == Ran and invariant)

  // The end of `/` comes after its failure, and changes nothing.
  run failureOfTheRootKeepsTheTerminationOpenTest = initWith(true)
    .then(failRoot)
    .expect(now.walker == RootFailed and now.failures == 1)
    .then(endActor)
    .then(askForTheEnd)
    .expect(not(now.isClosed) and not(now.isComplete) and now.callback == Kept and invariant)

  run stoppedRootFailsNoMoreTest = initWith(true)
    .then(stopRoot)
    .then(failRoot)
    .expect(now.walker == Walking and now.failures == 0)
    .then(endActor)
    .expect(now.walker == RootEnded and now.isComplete and invariant)

  // The end is under way, but it has not come to `/`.
  run rootFailsWhileTheSystemEndsTest = initWith(true)
    .then(askForTheEnd)
    .then(failRoot)
    .then(endActor)
    .expect(now.walker == RootFailed and not(now.isClosed) and invariant)

  run failedSystemClosesWhenItIsDroppedTest = initWith(false)
    .then(failRoot)
    .expect(not(now.isClosed))
    .then(abandon)
    .expect(now.isClosed and not(now.isComplete) and now.callback == Dropped and invariant)

  run droppedSystemWaitsForItsLastActorTest = initWith(true)
    .then(failRoot)
    .then(abandon)
    .expect(not(now.isClosed) and invariant)
    .then(endActor)
    .expect(now.isClosed and not(now.isComplete) and now.callback == Dropped and invariant)

  run rootFailsAfterTheSystemIsDroppedTest = initWith(true)
    .then(abandon)
    .then(failRoot)
    .then(endActor)
    .expect(now.isClosed and not(now.isComplete) and now.callback == Dropped and invariant)

  run closeByForceEndsTheRootTest = initWith(true)
    .then(closeByForce)
    .expect(now.walker == RootEnded and now.isComplete and now.callback == Dropped and invariant)

  run closeByForceComesAfterAFailureTest = initWith(true)
    .then(failRoot)
    .then(closeByForce)
    .expect(now.walker == RootFailed and now.isClosed and not(now.isComplete) and invariant)

  run refusedCallbacksKeepTheTerminationOpenTest = initWith(true)
    .then(askForTheEnd)
    .then(refuseTasks)
    .then(endActor)
    .expect(now.walker == RootEnded and now.isRefused and now.callback == Dropped)
    .expect(not(now.isClosed) and not(now.isComplete) and invariant)
    .then(closeByForce)
    .expect(now.isClosed and not(now.isComplete) and invariant)

  // The callbacks have not come to the dispatcher when the system is closed.
  run closeByForceComesBeforeTheRefusalTest = initWith(true)
    .then(askForTheEnd)
    .then(refuseTasks)
    .then(closeByForce)
    .expect(now.isComplete and now.callback == Dropped and invariant)

  run walkerLogsOnlyWhileItWalksTest = initWith(false)
    .then(sendToTheWalker(Watch))
    .then(tellMessage)
    .then(sendToTheWalker(Supervise))
    .expect(now.walker == Walking and now.unexpected == 2)
    .then(failRoot)
    .then(sendToTheWalker(Watch))
    .then(tellMessage)
    .expect(now.unexpected == 2 and invariant)
}
