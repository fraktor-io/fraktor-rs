// spec-kind: interface
// One gracefulStop of a target actor, from outside the actor system, with a
// stop message the target does not stop on by itself, so that its stop, the
// deadline, and other messages to the temporary watcher can come in any order.
//
// Pekko's gracefulStop (GracefulStopSupport.scala L59-69) makes a
// PromiseActorRef, sends Watch(target, ref) to the target, and then tells the
// target the stop message from noSender. The future of the ref maps the
// target's own Terminated to true, and anything else, including a Terminated
// of another actor, to false after sending Unwatch(target, ref). A failure,
// which is the AskTimeoutException of the deadline, sends Unwatch too and
// stays a failure. The deadline is scheduled when the ref is made, runs with
// nobody reading the future, and is cancelled once the future completes
// (AskSupport.scala L727-745). A target that has already stopped answers the
// Watch with its Terminated at once (DeathWatch: a Watch of a terminated actor
// is answered with DeathWatchNotification), and the stop message goes to dead
// letters. A message to the ref is sent to the ref its path resolves to:
// resolveActorRef walks from the root guardian, which answers `temp` with the
// container of the temporary actors (ActorRefProvider.scala L554-556,
// L636-664). Each action ends after what it sent has been handled.
//
// `s` is what an observer of the system sees: the future's result (Unread
// once the caller has dropped it), whether the target lives and is watched by
// the ref, how many times an Unwatch removed the ref from the target's
// watchers, how many stop messages the target received, whether the deadline
// is still armed, and how many Terminated of the ref a watcher of the ref got.
// An Unwatch of a watcher the target no longer has changes nothing on the
// target (DeathWatch.remWatcher removes and reports only a present watcher),
// so an Unwatch sent twice is one removal; the replay of the exact messages
// the target receives lives in the unit tests of graceful_stop. The watcher
// of the ref watches it right after Start: a ref that ends stops, and its
// watchers get its Terminated (PromiseActorRef.stop), so that watcher sees
// the ref end even after the caller dropped its future. `settled` is the
// result the ref completed with, and `settles` how many times it was decided.
module graceful_stop {
  type Outcome = Pending | Stopped | NotStopped | TimedOut | Unread
  type Action = Init | Start | StartStopped | TargetStops | OtherReply | ForeignTerminated | Expire | DropFuture
  type StopState = {
    outcome: Outcome,
    targetAlive: bool,
    watched: bool,
    unwatches: int,
    stopMessages: int,
    deadlineArmed: bool,
    refEnds: int,
  }

  var s: StopState
  var settled: Outcome
  // How many times the ref's result was decided.
  var settles: int
  var started: bool
  var lastAction: Action

  pure val idle: StopState = {
    outcome: Pending,
    targetAlive: true,
    watched: false,
    unwatches: 0,
    stopMessages: 0,
    deadlineArmed: false,
    refEnds: 0,
  }

  action init: bool = all {
    s' = idle,
    settled' = Pending,
    settles' = 0,
    started' = false,
    lastAction' = Init,
  }

  action transition(updated: StopState, result: Outcome, label: Action): bool = all {
    s' = updated,
    settled' = result,
    settles' = settles + (if (result != Pending and result != settled) 1 else 0),
    started' = true,
    lastAction' = label,
  }

  // The future the caller holds shows the ref's result until it is dropped.
  pure def shown(r: StopState, result: Outcome): Outcome =
    if (r.outcome == Unread) Unread else result

  // The ref completes once. A Terminated of the target keeps the watch, which
  // the target's death ends; any other result unwatches the target. Either
  // way the deadline is cancelled.
  pure def settle(r: StopState, current: Outcome, result: Outcome): StopState =
    if (current != Pending) r
    else {
      ...r,
      outcome: shown(r, result),
      watched: if (result == Stopped) r.watched else false,
      unwatches: if (result == Stopped or not(r.watched)) r.unwatches else r.unwatches + 1,
      deadlineArmed: false,
      refEnds: if (r.stopMessages == 1) r.refEnds + 1 else r.refEnds,
    }

  pure def nextSettled(current: Outcome, result: Outcome): Outcome =
    if (current != Pending) current else result

  // Watch, then the stop message, to a live target. The deadline is armed.
  action start: bool = all {
    not(started),
    transition({ ...s, watched: true, stopMessages: 1, deadlineArmed: true }, Pending, Start),
  }

  // The target has stopped before the gracefulStop: its Terminated answers
  // the Watch before the deadline, and the stop message is not received.
  action startStopped: bool = all {
    not(started),
    transition({ ...s, outcome: Stopped, targetAlive: false }, Stopped, StartStopped),
  }

  // The target stops; its Terminated reaches the ref.
  action targetStops: bool = all {
    started,
    s.targetAlive,
    transition(
      { ...settle(s, settled, Stopped), targetAlive: false, watched: false },
      nextSettled(settled, Stopped),
      TargetStops,
    ),
  }

  // A message that is not a Terminated reaches the ref.
  action otherReply: bool = all {
    started,
    transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), OtherReply),
  }

  // A Terminated of another actor reaches the ref.
  action foreignTerminated: bool = all {
    started,
    transition(settle(s, settled, NotStopped), nextSettled(settled, NotStopped), ForeignTerminated),
  }

  // The deadline passes and the scheduler runs it, whether or not anybody
  // reads the future.
  action expire: bool = all {
    started,
    transition(settle(s, settled, TimedOut), nextSettled(settled, TimedOut), Expire),
  }

  // The caller drops its future before it completes; the ref and its
  // deadline go on.
  action dropFuture: bool = all {
    started,
    settled == Pending,
    s.outcome != Unread,
    transition({ ...s, outcome: Unread }, settled, DropFuture),
  }

  action step: bool = any {
    start,
    startStopped,
    targetStops,
    otherReply,
    foreignTerminated,
    expire,
    dropFuture,
  }

  // Unwatch is sent exactly once when the ref completes with anything but
  // the target's Terminated, and never otherwise.
  val unwatchOnce: bool =
    s.unwatches == (if (settled == NotStopped or settled == TimedOut) 1 else 0)

  // A completed ref leaves no deadline armed, and a pending started one has
  // its deadline armed.
  val deadlineEnds: bool =
    s.deadlineArmed == (started and settled == Pending)

  // The target stays watched by the ref only while the ref is pending.
  val watchEnds: bool =
    s.watched implies (settled == Pending and s.targetAlive)

  // The caller sees the result the ref completed with, until it drops it.
  val resultShown: bool =
    s.outcome == Unread or s.outcome == settled

  // Only a live target receives the stop message, once.
  val stopSentOnce: bool =
    s.stopMessages <= 1 and (lastAction == StartStopped implies s.stopMessages == 0)

  // The ref's result is decided once, and a decided result never changes.
  val settlesOnce: bool = settles == (if (settled == Pending) 0 else 1)

  // The watcher placed on the ref after Start sees it end exactly once, when
  // its result is decided, whether or not the caller still holds the future.
  val refEndsOnce: bool =
    s.refEnds == (if (s.stopMessages == 1 and settled != Pending) 1 else 0)

  val invariant: bool = unwatchOnce and deadlineEnds and watchEnds and resultShown and stopSentOnce and settlesOnce
    and refEndsOnce

  // Broken transitions (not connected to `step`) for negative controls.
  action bugSettleKeepsDeadline: bool = all {
    started,
    settled == Pending,
    transition({ ...settle(s, settled, NotStopped), deadlineArmed: true }, NotStopped, OtherReply),
  }
  action bugTimeoutKeepsWatch: bool = all {
    started,
    settled == Pending,
    transition({ ...s, outcome: shown(s, TimedOut), deadlineArmed: false }, TimedOut, Expire),
  }
  action bugTerminatedUnwatches: bool = all {
    started,
    settled == Pending,
    transition(
      { ...settle(s, settled, NotStopped), outcome: shown(s, Stopped), targetAlive: false },
      Stopped,
      TargetStops,
    ),
  }
  action bugExpireAfterStop: bool = all {
    settled == Stopped,
    transition({ ...s, outcome: shown(s, TimedOut), refEnds: s.refEnds + 1 }, TimedOut, Expire),
  }

  action bugStepSettleKeepsDeadline: bool = any { start, bugSettleKeepsDeadline }
  action bugStepTimeoutKeepsWatch: bool = any { start, bugTimeoutKeepsWatch }
  action bugStepTerminatedUnwatches: bool = any { start, bugTerminatedUnwatches }
  action bugStepExpireAfterStop: bool = any { start, targetStops, bugExpireAfterStop }

  run stopTest = init
    .then(start).expect(s.outcome == Pending and s.watched and s.stopMessages == 1 and s.deadlineArmed and invariant)
    .then(targetStops).expect(s.outcome == Stopped and not(s.targetAlive) and s.unwatches == 0 and not(s.deadlineArmed) and invariant)
    .then(expire).expect(s.outcome == Stopped and s.unwatches == 0 and invariant)
    .then(otherReply).expect(s.outcome == Stopped and s.unwatches == 0 and invariant)

  run alreadyStoppedTest = init
    .then(startStopped).expect(s.outcome == Stopped and s.stopMessages == 0 and s.unwatches == 0 and not(s.deadlineArmed) and invariant)
    .then(expire).expect(s.outcome == Stopped and s.unwatches == 0 and invariant)

  run otherReplyTest = init
    .then(start)
    .then(otherReply).expect(s.outcome == NotStopped and not(s.watched) and s.unwatches == 1 and not(s.deadlineArmed) and invariant)
    .then(targetStops).expect(s.outcome == NotStopped and not(s.targetAlive) and s.unwatches == 1 and invariant)
    .then(expire).expect(s.outcome == NotStopped and s.unwatches == 1 and invariant)

  run foreignTerminatedTest = init
    .then(start)
    .then(foreignTerminated).expect(s.outcome == NotStopped and not(s.watched) and s.unwatches == 1 and not(s.deadlineArmed) and invariant)
    .then(otherReply).expect(s.outcome == NotStopped and s.unwatches == 1 and invariant)

  run expireTest = init
    .then(start)
    .then(expire).expect(s.outcome == TimedOut and not(s.watched) and s.unwatches == 1 and not(s.deadlineArmed) and invariant)
    .then(targetStops).expect(s.outcome == TimedOut and not(s.targetAlive) and s.unwatches == 1 and invariant)
    .then(otherReply).expect(s.outcome == TimedOut and s.unwatches == 1 and invariant)

  run unreadExpireTest = init
    .then(start)
    .then(dropFuture).expect(s.outcome == Unread and s.watched and s.deadlineArmed and s.refEnds == 0 and invariant)
    .then(expire).expect(settled == TimedOut and not(s.watched) and s.unwatches == 1 and not(s.deadlineArmed) and s.refEnds == 1 and invariant)
    .then(targetStops).expect(not(s.targetAlive) and s.unwatches == 1 and s.refEnds == 1 and invariant)

  run unreadStopTest = init
    .then(start)
    .then(dropFuture)
    .then(targetStops).expect(settled == Stopped and s.unwatches == 0 and not(s.deadlineArmed) and s.refEnds == 1 and invariant)
    .then(expire).expect(s.unwatches == 0 and s.refEnds == 1 and invariant)

  // Negative controls: each broken transition violates `invariant`.
  run settleKeepsDeadlineViolatesInvariantTest = init
    .then(start)
    .then(bugSettleKeepsDeadline).expect(s.deadlineArmed and not(invariant))

  run timeoutKeepsWatchViolatesInvariantTest = init
    .then(start)
    .then(bugTimeoutKeepsWatch).expect(s.unwatches == 0 and s.watched and not(invariant))

  run terminatedUnwatchesViolatesInvariantTest = init
    .then(start)
    .then(bugTerminatedUnwatches).expect(s.unwatches == 1 and not(invariant))

  run expireAfterStopViolatesInvariantTest = init
    .then(start)
    .then(targetStops)
    .then(bugExpireAfterStop).expect(s.outcome == TimedOut and settles == 2 and not(invariant))
}
