// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// `pipe_to_self` of the typed `ActorContext` (#2468), modeling the contract of Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/scaladsl/ActorContext.scala:331-338`
//   (`pipeToSelf`: the result of the future, adapted by the function, is sent
//   to the actor itself)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:280-294`
//   (`future.onComplete(value => self ! AdaptMessage(value, mapResult))(parasitic)`:
//   the function does not run when the future completes; an `AdaptMessage`
//   carries it to the actor)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/adapter/ActorAdapter.scala:108-114`, `:202-222`
//   (the actor runs the function through `withSafelyAdapted`; a function that
//   fails is the signal `MessageAdaptionFailure`)
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/BehaviorImpl.scala:73-76`
//   (a behavior that leaves `MessageAdaptionFailure` unhandled throws its
//   cause, so its supervisor restarts it)
// - `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SupervisionSpec.scala:1582-1615`
// - `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextPipeToSelfSpec.scala:45-102`
//
// Written from the contract. One typed actor, supervised with `restart`,
// pipes one future at a time to itself. The future is complete when it is
// piped (`pipeReady`) or its source completes it later from outside the
// actor (`complete`). The function maps the result to "ok" or "ko", or fails
// (`MapFails`). Each action is one delivery the system is driven through to
// rest.
//
// Rust-specific path, with no Pekko counterpart: a Rust future runs only when
// it is polled, and a poll re-enters the future. fraktor polls it once where
// `pipe_to_self` is called; after that a wake never polls it on the waker's
// stack: it hands one run to a later turn of the system's poller, and a run
// polls the future once. `wakeStep`, `pollStartStep` and `pollEndStep` are
// that poller, whose states are `Idle` (waiting for a wake), `Scheduled` (a
// run is handed over), `Polling`, `Notified` (woken while polled) and `Done`
// (the result was sent). Between actions `drive` is `Idle`, `Done`, `NoPipe`
// before the first pipe, or `Dropped` once a pending future was dropped.
// `live` counts the piped futures not dropped yet.
//
// The three Rust-specific abnormal transitions:
// - in-flight/deferred (`completeBehindStop`): the result reaches the
//   mailbox, and the actor stops before it handles it; the function never
//   runs and the result goes to dead letters.
// - an unexecuted `Drop` (`dropSource`): the source drops the future's waker
//   without waking it; the future is dropped, nothing is sent and the
//   function never runs.
// - callback re-entrance (`completeReentrant`): the future wakes itself while
//   it is polled; the poller hands another run over instead of losing the
//   wake or polling again in the same run. Two wakes before the run
//   (`wakeTwice`) hand one run over.
// - the system stops (`stopSystem`) while the source keeps the waker of a
//   pending future: the system's poller releases the future on its own
//   thread as it stops, so a later wake (`wakeAfterStop`) finds the poller
//   done, hands nothing over and releases nothing on the waker's stack. A
//   future piped after the poller stopped is released where it is piped.
//   While another caller creates the system's poller, a pipe is queued as
//   `Deferred` without blocking or spinning (`pipePendingWhilePollerCreating`)
//   and handed to the poller once creation finishes (`pollerCreationCompletes`),
//   so its result is delivered without waiting for unrelated messages and
//   survives supervisor restarts (`restartActor`). A system stop
//   (`stopSystem`) waits for the creation in progress, which hands the
//   deferred pipe to the poller; the poller takes its first poll before the
//   stop of the user actors reaches it, and the stop then releases the
//   future. A future that was already complete when it was piped
//   (`pipeReadyWhilePollerCreating`) sends its result with that first poll,
//   whether the creation completes or the system stops; at a system stop
//   that result either reaches the actor ahead of its stop (`stopSystem`) or
//   is dead-lettered when actor termination wins the race
//   (`stopSystemBehindStop`). A stop that reaches
//   the poller before that poll releases the future unpolled, as
//   `dropScheduledRun` does. Stopping the piping actor leaves the pipe
//   queued so its result goes to dead letters once the poller finishes.
//   A creation that fails (`pollerCreationFails`) leaves the system without a
//   poller to keep the deferred pipe, as a poller that has stopped does not
//   keep it either: the pipe then takes the one poll `pipe_to_self` takes
//   where no poller keeps the future, so a future that was already complete
//   when it was piped (`pipeReadyWhilePollerCreating`) delivers its result.
//   When another actor took the poller's name first (`takePollerName`), the
//   poller takes the name with a number after it, so the stop releases the
//   futures all the same.
//
// Scope & check size: bounded by `max_steps` in
// `quint-verify/typed_pipe_to_self.json`.
module typed_pipe_to_self {
  pure val Running = "running"
  pure val Stopped = "stopped"

  pure val NoPipe = "none"
  pure val Deferred = "deferred"
  // A future that was already complete when it was piped while the poller is
  // created, queued for the poller. Its outcome is `Ok`: the outcomes are
  // handled alike whichever poll sends them.
  pure val DeferredReady = "deferred-ready"
  pure val Idle = "idle"
  pure val Scheduled = "scheduled"
  pure val Polling = "polling"
  pure val Notified = "notified"
  pure val Done = "done"
  pure val Dropped = "dropped"
  pure val PollerStates = Set(Idle, Scheduled, Polling, Notified, Done)

  pure val Ok = "ok"
  pure val Ko = "ko"
  pure val MapFails = "map-fails"
  pure val Outcomes = Set(Ok, Ko, MapFails)

  // Observed by the MBT replay.
  var status: str
  var starts: int
  var handled: List[str]
  var signals: List[str]
  var polls: int
  var live: int
  var mapRuns: int
  // The contract's bookkeeping.
  var drive: str
  var sourceCompleted: bool
  var completions: int
  var deadLettered: int
  var mapFailures: int
  var actorRestarts: int
  var deferredDroppedOnRestart: bool
  var pollerGone: bool
  var nameTaken: bool
  var pollerReady: bool
  var parkedClosed: bool
  var parkedRuns: int

  // A wake: an idle poller hands one run to a later turn; a wake while a run
  // is outstanding changes nothing; a wake while the future is polled asks
  // for another run when the poll ends; a done poller ignores it.
  pure def wakeStep(state: str): { next: str, schedule: bool } =
    if (state == Idle) { next: Scheduled, schedule: true }
    else if (state == Scheduled) { next: Scheduled, schedule: false }
    else if (state == Polling or state == Notified) { next: Notified, schedule: false }
    else { next: state, schedule: false }

  // The start of a run: only the run handed over polls the future.
  pure def pollStartStep(state: str): { next: str, poll: bool } =
    if (state == Scheduled) { next: Polling, poll: true }
    else { next: state, poll: false }

  // The end of a poll: a ready future is done; a pending one waits for a
  // wake, unless it was woken while polled, which hands another run over.
  pure def pollEndStep(state: str, ready: bool): { next: str, again: bool } =
    if (ready) { next: Done, again: false }
    else if (state == Notified) { next: Scheduled, again: true }
    else if (state == Polling) { next: Idle, again: false }
    else { next: state, again: false }

  // The end of a poll that left the future pending, and what the run that
  // polled does next, decided from the state the poll ends in: a poller done
  // then was stopped during this poll, and the run releases the future. No
  // run decides from a state a later run moved on.
  pure def pendingPollEndStep(state: str): { next: str, again: bool, release: bool } =
    if (state == Notified) { next: Scheduled, again: true, release: false }
    else if (state == Polling) { next: Idle, again: false, release: false }
    else if (state == Done) { next: Done, again: false, release: true }
    else { next: state, again: false, release: false }

  // A run dropped before it runs: the poller is done and releases the future.
  pure def runDropStep(state: str): { next: str, release: bool } =
    if (state == Scheduled) { next: Done, release: true }
    else { next: state, release: false }

  // The system that polls the future stops: the poller is done, and a future
  // that is not being polled is released now; one being polled is released
  // by its run when the poll ends, which finds the poller done.
  pure def stopStep(state: str): { next: str, release: bool } =
    if (state == Idle or state == Scheduled) { next: Done, release: true }
    else { next: Done, release: false }

  // A future piped and not yet done: held by the poller, or queued for it
  // while it is created.
  pure def waits(state: str): bool = state == Idle or state == Deferred or state == DeferredReady

  // Parks a delayed run for an unkept future, or refuses it once closed.
  pure def parkStep(closed: bool, held: int): { held: int, refused: bool } =
    if (closed) { held: held, refused: true }
    else { held: 1, refused: false }

  // Closes the parked slot and takes any run parked before.
  pure def closeParkedStep(held: int): { closed: bool, held: int, taken: int } =
    { closed: true, held: 0, taken: held }

  action init = all {
    status' = Running,
    starts' = 1,
    handled' = [],
    signals' = [],
    polls' = 0,
    live' = 0,
    mapRuns' = 0,
    drive' = NoPipe,
    sourceCompleted' = false,
    completions' = 0,
    deadLettered' = 0,
    mapFailures' = 0,
    actorRestarts' = 0,
    deferredDroppedOnRestart' = false,
    pollerGone' = false,
    nameTaken' = false,
    pollerReady' = false,
    parkedClosed' = false,
    parkedRuns' = 0,
  }

  // The result was sent to the actor after `newPolls` polls and the future
  // dropped. A running actor runs the function and handles what it returns,
  // or restarts when it fails; a stopped one, or one stopped before the
  // result (`behindStop`), never runs it and the result goes to dead letters.
  // A delivery that `endsPoller` leaves the system without a poller.
  action deliver(outcome: str, newPolls: int, behindStop: bool, marksReady: bool, endsPoller: bool): bool = {
    val reaches = status == Running and not(behindStop)
    val runs = reaches
    val fails = reaches and outcome == MapFails
    all {
      status' = if (behindStop) Stopped else status,
      starts' = if (fails) starts + 1 else starts,
      handled' = if (reaches and not(fails)) handled.append(outcome) else handled,
      signals' = if (fails) signals.append("PreRestart") else signals,
      polls' = polls + newPolls,
      live' = 0,
      mapRuns' = if (runs) mapRuns + 1 else mapRuns,
      drive' = Done,
      sourceCompleted' = true,
      completions' = completions + 1,
      deadLettered' = if (reaches) deadLettered else deadLettered + 1,
      mapFailures' = if (fails) mapFailures + 1 else mapFailures,
      actorRestarts' = actorRestarts,
      deferredDroppedOnRestart' = deferredDroppedOnRestart,
      pollerGone' = (pollerGone or endsPoller),
      nameTaken' = nameTaken,
      pollerReady' = if (marksReady and not(pollerGone)) true else pollerReady,
      parkedClosed' = parkedClosed,
      parkedRuns' = parkedRuns,
    }
  }

  // The poller holds the pending future after `newPolls` polls.
  action stayIdle(newPolls: int, completed: bool): bool = all {
    drive' = Idle,
    live' = 1,
    polls' = polls + newPolls,
    sourceCompleted' = completed,
    status' = status,
    starts' = starts,
    handled' = handled,
    signals' = signals,
    mapRuns' = mapRuns,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = pollerGone,
    nameTaken' = nameTaken,
    pollerReady' = pollerReady,
    parkedClosed' = parkedClosed,
    parkedRuns' = parkedRuns,
  }

  // The future was released after `newPolls` polls, its result never sent,
  // as a failed poller creation leaves it.
  action released(newPolls: int): bool = all {
    drive' = Dropped,
    live' = 0,
    polls' = polls + newPolls,
    sourceCompleted' = sourceCompleted,
    status' = status,
    starts' = starts,
    handled' = handled,
    signals' = signals,
    mapRuns' = mapRuns,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = true,
    nameTaken' = nameTaken,
    pollerReady' = pollerReady,
    parkedClosed' = false,
    parkedRuns' = 0,
  }

  // The behavior pipes a future that is already complete: `pipe_to_self`
  // polls it once and sends its result.
  action pipeReady(outcome: str): bool = all {
    status == Running,
    not(waits(drive)),
    Outcomes.contains(outcome),
    pollEndStep(pollStartStep(Scheduled).next, true).next == Done,
    deliver(outcome, 1, false, true, false),
  }

  // The behavior pipes a future whose source completes it later. Once the
  // system's poller has stopped, the future is released where it is piped,
  // after its first poll.
  action pipePending: bool = {
    val polled = pendingPollEndStep(pollStartStep(Scheduled).next)
    val dropsHere = pollerGone and stopStep(polled.next).release
    all {
      status == Running,
      not(waits(drive)),
      polled.next == Idle,
      drive' = if (dropsHere) Dropped else Idle,
      live' = if (dropsHere) 0 else 1,
      polls' = polls + 1,
      sourceCompleted' = false,
      status' = status,
      starts' = starts,
      handled' = handled,
      signals' = signals,
      mapRuns' = mapRuns,
      completions' = completions,
      deadLettered' = deadLettered,
      mapFailures' = mapFailures,
      actorRestarts' = actorRestarts,
      deferredDroppedOnRestart' = deferredDroppedOnRestart,
      pollerGone' = pollerGone,
      nameTaken' = nameTaken,
      pollerReady' = if (pollerGone) pollerReady else true,
      parkedClosed' = if (dropsHere) false else parkedClosed,
      parkedRuns' = if (dropsHere) 0 else parkedRuns,
    }
  }

  // The source completes the future and wakes it; the run polls it.
  // The `drive != Idle` branch is unreachable in the real spec (ruled out by
  // `readyPollerDrainsDeferred` and `deferredSurvivesRestart`), and exists so
  // negative-control mutants produce complete diverging traces for MBT.
  action complete(outcome: str): bool = {
    val handed = pollStartStep(wakeStep(drive).next)
    all {
      not(pollerGone),
      drive == Idle or (drive == Deferred and pollerReady) or (drive == Dropped and deferredDroppedOnRestart),
      Outcomes.contains(outcome),
      if (drive == Idle) {
        all {
          handed.poll,
          pollEndStep(handed.next, true).next == Done,
          deliver(outcome, 1, false, false, false),
        }
      } else {
        all {
          status' = status,
          starts' = starts,
          handled' = handled,
          signals' = signals,
          polls' = polls,
          live' = live,
          mapRuns' = mapRuns,
          drive' = drive,
          sourceCompleted' = true,
          completions' = completions,
          deadLettered' = deadLettered,
          mapFailures' = mapFailures,
          actorRestarts' = actorRestarts,
          deferredDroppedOnRestart' = deferredDroppedOnRestart,
          pollerGone' = pollerGone,
          nameTaken' = nameTaken,
          pollerReady' = pollerReady,
          parkedClosed' = parkedClosed,
          parkedRuns' = parkedRuns,
        }
      },
    }
  }

  // The source completes the future, which wakes itself when it is polled
  // first and is ready the second time.
  action completeReentrant(outcome: str): bool = {
    val firstRun = pollStartStep(wakeStep(drive).next)
    val firstEnd = pendingPollEndStep(wakeStep(firstRun.next).next)
    val secondRun = pollStartStep(firstEnd.next)
    all {
      not(pollerGone),
      drive == Idle,
      Outcomes.contains(outcome),
      firstRun.poll,
      if (firstEnd.again and secondRun.poll) deliver(outcome, 2, false, false, false) else stayIdle(1, true),
    }
  }

  // The source wakes the future without completing it.
  action wakeSpurious: bool = {
    val handed = pollStartStep(wakeStep(drive).next)
    all {
      not(pollerGone),
      drive == Idle,
      handed.poll,
      pendingPollEndStep(handed.next).next == Idle,
      stayIdle(1, false),
    }
  }

  // The source wakes the future twice without completing it before the run
  // the first wake handed over polls it.
  action wakeTwice: bool = {
    val first = wakeStep(drive)
    val second = wakeStep(first.next)
    val firstRun = pollStartStep(second.next)
    val afterFirst = if (firstRun.poll) pendingPollEndStep(firstRun.next).next else firstRun.next
    val secondRun = pollStartStep(afterFirst)
    val polls = (if (firstRun.poll) 1 else 0) + (if (second.schedule and secondRun.poll) 1 else 0)
    all {
      not(pollerGone),
      drive == Idle,
      first.schedule,
      stayIdle(polls, false),
    }
  }

  // The source completes the future, and the actor is stopped before it
  // handles the result.
  action completeBehindStop(outcome: str): bool = all {
    not(pollerGone),
    drive == Idle,
    status == Running,
    Outcomes.contains(outcome),
    deliver(outcome, 1, true, false, false),
  }

  // The system stops while the source keeps the waker of the pending
  // future: its poller releases the future as it stops, whatever name the
  // poller took. A deferred pipe takes its first poll before the stop
  // releases it: the stop waits for the creation in progress, whose poller
  // polls the pipe before the stop of the user actors reaches it. That poll
  // sends the result of a future that was already complete, which either
  // reaches the actor ahead of its stop (`stopSystem`) or is dead-lettered
  // when actor termination wins the race (`stopSystemBehindStop`).
  action stopSystem: bool = {
    val firstPolls = if (drive == Deferred) 1 else 0
    val stopped = if (drive == Deferred) { next: Done, release: true } else stopStep(drive)
    val releases = stopped.release
    if (drive == DeferredReady) all {
      not(pollerGone),
      deliver(Ok, 1, false, true, true),
    } else all {
      not(pollerGone),
      drive == Idle or drive == Deferred,
      pollerGone' = true,
      nameTaken' = nameTaken,
      pollerReady' = pollerReady,
      parkedClosed' = parkedClosed,
      parkedRuns' = parkedRuns,
      drive' = if (releases) Dropped else drive,
      live' = if (releases) 0 else live,
      status' = status,
      starts' = starts,
      handled' = handled,
      signals' = signals,
      polls' = polls + firstPolls,
      mapRuns' = mapRuns,
      sourceCompleted' = sourceCompleted,
      completions' = completions,
      deadLettered' = deadLettered,
      mapFailures' = mapFailures,
      actorRestarts' = actorRestarts,
      deferredDroppedOnRestart' = deferredDroppedOnRestart,
    }
  }

  // The system stops while a deferred ready pipe is queued, and the actor
  // terminates before handling the result that the poller's first poll sent:
  // the function never runs and the result goes to dead letters.
  action stopSystemBehindStop: bool = {
    val stopsBeforeDelivery = true
    all {
      not(pollerGone),
      drive == DeferredReady,
      status == Running,
      deliver(Ok, 1, stopsBeforeDelivery, true, true),
    }
  }

  // After the system stopped, the source wakes the future whose waker it
  // kept: the poller is done and hands nothing over.
  action wakeAfterStop: bool = all {
    pollerGone,
    drive != NoPipe,
    not(wakeStep(Done).schedule),
    status' = status,
    starts' = starts,
    handled' = handled,
    signals' = signals,
    polls' = polls,
    live' = live,
    mapRuns' = mapRuns,
    drive' = drive,
    sourceCompleted' = sourceCompleted,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = pollerGone,
    nameTaken' = nameTaken,
    pollerReady' = pollerReady,
    parkedClosed' = parkedClosed,
    parkedRuns' = parkedRuns,
  }

  // The behavior pipes a future while another caller creates the system's
  // poller: the pipe is queued without blocking or spinning and without
  // polling on the caller's stack yet.
  action deferPipe(ready: bool): bool = all {
    status == Running,
    not(pollerReady),
    not(pollerGone),
    not(waits(drive)),
    drive' = if (ready) DeferredReady else Deferred,
    live' = 1,
    sourceCompleted' = ready,
    polls' = polls,
    status' = status,
    starts' = starts,
    handled' = handled,
    signals' = signals,
    mapRuns' = mapRuns,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = pollerGone,
    nameTaken' = nameTaken,
    pollerReady' = pollerReady,
    parkedClosed' = parkedClosed,
    parkedRuns' = parkedRuns,
  }

  // A pending future piped while the poller is created.
  action pipePendingWhilePollerCreating: bool = deferPipe(false)

  // A future that is already complete, piped while the poller is created.
  action pipeReadyWhilePollerCreating: bool = deferPipe(true)

  // The in-progress poller extension creation fails, or finishes without a
  // poller that keeps the deferred pipe: the pipe takes the one poll
  // `pipe_to_self` takes where no poller keeps the future, which delivers
  // the result of a future that was already complete, and later pipes find
  // no poller.
  action pollerCreationFails: bool = {
    val fallbackPolls = true
    all {
      not(pollerReady),
      not(pollerGone),
      drive == DeferredReady,
      if (fallbackPolls) deliver(Ok, 1, false, false, true) else released(0),
    }
  }

  // The in-progress poller extension creation finishes: queued deferred pipes
  // are handed directly to the poller actor without waiting for any unrelated
  // message to the piping actor (property 1). The poller keeps the pipe, and
  // its first poll sends the result of a future that was already complete.
  action pollerCreationCompletes: bool = {
    val wakesDeferred = true
    all {
      not(pollerReady),
      not(pollerGone),
      drive == Deferred or drive == DeferredReady or (drive == Dropped and deferredDroppedOnRestart),
      if (drive == DeferredReady and wakesDeferred) deliver(Ok, 1, false, true, false) else all {
        pollerReady' = true,
        drive' = if (drive == Deferred and wakesDeferred) Idle else drive,
        polls' = if (drive == Deferred and wakesDeferred) polls + 1 else polls,
        live' = live,
        status' = status,
        starts' = starts,
        handled' = handled,
        signals' = signals,
        mapRuns' = mapRuns,
        sourceCompleted' = sourceCompleted,
        completions' = completions,
        deadLettered' = deadLettered,
        mapFailures' = mapFailures,
        actorRestarts' = actorRestarts,
        deferredDroppedOnRestart' = deferredDroppedOnRestart,
        pollerGone' = pollerGone,
        nameTaken' = nameTaken,
        parkedClosed' = parkedClosed,
        parkedRuns' = parkedRuns,
      },
    }
  }

  // The actor restarts under supervision (recreating `ActorAdapterState`):
  // queued deferred pipes live in the system's pending extension registry,
  // not in per-incarnation state, so they survive the restart (property 4).
  action restartActor: bool = {
    val keepsDeferred = true
    val dropsDeferred = (drive == Deferred) and not(keepsDeferred)
    all {
      status == Running,
      starts' = starts + 1,
      signals' = signals.append("PreRestart"),
      actorRestarts' = actorRestarts + 1,
      deferredDroppedOnRestart' = (deferredDroppedOnRestart or dropsDeferred),
      drive' = if (dropsDeferred) Dropped else drive,
      live' = if (dropsDeferred) 0 else live,
      status' = status,
      handled' = handled,
      polls' = polls,
      mapRuns' = mapRuns,
      sourceCompleted' = sourceCompleted,
      completions' = completions,
      deadLettered' = deadLettered,
      mapFailures' = mapFailures,
      pollerGone' = pollerGone,
      nameTaken' = nameTaken,
      pollerReady' = pollerReady,
      parkedClosed' = parkedClosed,
      parkedRuns' = parkedRuns,
    }
  }

  // Another actor takes the poller's name before the first pipe: the poller
  // takes the name with a number after it, polls as before and releases the
  // futures as it stops; the other actor is handed nothing.
  action takePollerName: bool = all {
    drive == NoPipe,
    not(pollerGone),
    not(nameTaken),
    nameTaken' = true,
    status' = status,
    starts' = starts,
    handled' = handled,
    signals' = signals,
    polls' = polls,
    live' = live,
    mapRuns' = mapRuns,
    drive' = drive,
    sourceCompleted' = sourceCompleted,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = pollerGone,
    pollerReady' = pollerReady,
    parkedClosed' = parkedClosed,
    parkedRuns' = parkedRuns,
  }

  // The actor is stopped.
  action stopActor: bool = all {
    status == Running,
    status' = Stopped,
    starts' = starts,
    handled' = handled,
    signals' = signals,
    polls' = polls,
    live' = live,
    mapRuns' = mapRuns,
    drive' = drive,
    sourceCompleted' = sourceCompleted,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = pollerGone,
    nameTaken' = nameTaken,
    pollerReady' = pollerReady,
    parkedClosed' = parkedClosed,
    parkedRuns' = parkedRuns,
  }

  // The source drops the future's waker without waking it.
  action dropSource: bool = all {
    drive == Idle,
    drive' = Dropped,
    live' = 0,
    status' = status,
    starts' = starts,
    handled' = handled,
    signals' = signals,
    polls' = polls,
    mapRuns' = mapRuns,
    sourceCompleted' = sourceCompleted,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = pollerGone,
    nameTaken' = nameTaken,
    pollerReady' = pollerReady,
    parkedClosed' = parkedClosed,
    parkedRuns' = parkedRuns,
  }

  // A run handed over by a wake is dropped before it runs (as when the
  // system tears down while a run is queued): `runDropStep` marks the poller
  // done and releases the future.
  action dropScheduledRun: bool = {
    val woken = wakeStep(drive)
    val dropped = runDropStep(woken.next)
    all {
      not(pollerGone),
      drive == Idle,
      woken.schedule,
      status' = Stopped,
      starts' = starts,
      handled' = handled,
      signals' = signals,
      polls' = polls,
      live' = if (dropped.release) 0 else live,
      mapRuns' = mapRuns,
      drive' = if (dropped.release) Dropped else drive,
      sourceCompleted' = sourceCompleted,
      completions' = completions,
      deadLettered' = deadLettered,
      mapFailures' = mapFailures,
      actorRestarts' = actorRestarts,
      deferredDroppedOnRestart' = deferredDroppedOnRestart,
      pollerGone' = true,
      nameTaken' = nameTaken,
      pollerReady' = pollerReady,
      parkedClosed' = parkedClosed,
      parkedRuns' = parkedRuns,
    }
  }

  // A delayed wake of an unkept future hands a run to `ParkedRun`: parked
  // while open, refused once closed.
  action parkDelayedRun: bool = {
    val parked = parkStep(parkedClosed, parkedRuns)
    all {
      pollerGone,
      drive == Dropped,
      parkedRuns' = parked.held,
      parkedClosed' = parkedClosed,
      status' = status,
      starts' = starts,
      handled' = handled,
      signals' = signals,
      polls' = polls,
      live' = live,
      mapRuns' = mapRuns,
      drive' = drive,
      sourceCompleted' = sourceCompleted,
      completions' = completions,
      deadLettered' = deadLettered,
      mapFailures' = mapFailures,
      actorRestarts' = actorRestarts,
      deferredDroppedOnRestart' = deferredDroppedOnRestart,
      pollerGone' = pollerGone,
      nameTaken' = nameTaken,
      pollerReady' = pollerReady,
    }
  }

  // The piping actor closes `ParkedRun` after releasing the unkept future,
  // taking any run parked before to drop outside the lock.
  action closeParkedRun: bool = {
    val closed = closeParkedStep(parkedRuns)
    all {
      pollerGone,
      drive == Dropped,
      not(parkedClosed),
      parkedClosed' = closed.closed,
      parkedRuns' = closed.held,
      status' = status,
      starts' = starts,
      handled' = handled,
      signals' = signals,
      polls' = polls,
      live' = live,
      mapRuns' = mapRuns,
      drive' = drive,
      sourceCompleted' = sourceCompleted,
      completions' = completions,
      deadLettered' = deadLettered,
      mapFailures' = mapFailures,
      actorRestarts' = actorRestarts,
      deferredDroppedOnRestart' = deferredDroppedOnRestart,
      pollerGone' = pollerGone,
      nameTaken' = nameTaken,
      pollerReady' = pollerReady,
    }
  }

  // The actor is told a message of its own type.
  action tellMessage: bool = all {
    handled' = if (status == Running) handled.append("message") else handled,
    status' = status,
    starts' = starts,
    signals' = signals,
    polls' = polls,
    live' = live,
    mapRuns' = mapRuns,
    drive' = drive,
    sourceCompleted' = sourceCompleted,
    completions' = completions,
    deadLettered' = deadLettered,
    mapFailures' = mapFailures,
    actorRestarts' = actorRestarts,
    deferredDroppedOnRestart' = deferredDroppedOnRestart,
    pollerGone' = pollerGone,
    nameTaken' = nameTaken,
    pollerReady' = pollerReady,
    parkedClosed' = parkedClosed,
    parkedRuns' = parkedRuns,
  }

  action step = any {
    nondet outcome = Outcomes.oneOf()
    any {
      pipeReady(outcome),
      complete(outcome),
      completeReentrant(outcome),
      completeBehindStop(outcome),
    },
    pipePending,
    wakeSpurious,
    wakeTwice,
    takePollerName,
    pipePendingWhilePollerCreating,
    pipeReadyWhilePollerCreating,
    pollerCreationFails,
    pollerCreationCompletes,
    restartActor,
    stopSystem,
    stopSystemBehindStop,
    wakeAfterStop,
    stopActor,
    dropSource,
    dropScheduledRun,
    parkDelayedRun,
    closeParkedRun,
    tellMessage,
  }

  // The poller: only an idle poller hands a run over on a wake, so at most
  // one run is outstanding.
  pure val onlyIdleSchedulesOnWake = PollerStates.forall(state => wakeStep(state).schedule == (state == Idle))
  // The poller: only the run handed over polls the future.
  pure val onlyScheduledRunPolls = PollerStates.forall(state => pollStartStep(state).poll == (state == Scheduled))
  // The poller: a wake during a poll hands another run over when the poll
  // ends pending (via `pendingPollEndStep`, which the runtime uses).
  pure val wakeDuringPollIsKept = and {
    pendingPollEndStep(wakeStep(Polling).next).again,
    pendingPollEndStep(wakeStep(Polling).next).next == Scheduled,
  }
  // The poller: a run dropped before it runs leaves the poller done and
  // releases the future, and only the run handed over does.
  pure val aDroppedRunReleases = and {
    runDropStep(Scheduled) == { next: Done, release: true },
    PollerStates.forall(state => runDropStep(state).release == (state == Scheduled)),
  }
  // The poller: a system stop leaves every poller done and releases now only
  // a future that is not being polled; a poll that ends pending after the
  // stop leaves the poller done, and its run releases the future.
  pure val aSystemStopReleases = and {
    PollerStates.forall(state => stopStep(state).next == Done),
    PollerStates.forall(state => stopStep(state).release == (state == Idle or state == Scheduled)),
    pollEndStep(Done, false) == { next: Done, again: false },
  }
  // The poller: a run releases the future at the end of a pending poll only
  // when the poller is done then, which a stop during the poll leaves it,
  // and the end moves the state and `again` flag as `pollEndStep` does.
  pure val aRunReleasesOnlyWhenStoppedDuringItsPoll = and {
    PollerStates.forall(state => pendingPollEndStep(state).release == (state == Done)),
    pendingPollEndStep(stopStep(Polling).next).release,
    PollerStates.forall(state => pendingPollEndStep(state).next == pollEndStep(state, false).next),
    PollerStates.forall(state => pendingPollEndStep(state).again == pollEndStep(state, false).again),
  }
  // The poller: a done poller stays done and is not polled again.
  pure val doneStaysDone = wakeStep(Done).next == Done and not(pollStartStep(Done).poll)

  // A closed `ParkedRun` never holds a run (no `ParkedRun -> PipedRun -> PipePoller` cycle).
  val closedParkedHoldsNoRun = parkedClosed implies parkedRuns == 0

  // The function runs only in the actor, once per result it handles; every
  // other result goes to dead letters. A future released before it
  // completed (as by `stopSystem`, `dropSource` or `dropScheduledRun`) has
  // no result, and is counted neither as a completion nor as a dead letter.
  val everyResultRunsOrIsDeadLettered = mapRuns + deadLettered == completions

  // A completed source never leaves the poller waiting or deferred.
  val completedNeverWaits = sourceCompleted implies (drive != Idle and drive != Deferred)

  // No poller is left with a run handed over that nothing will run.
  val noPollerLeftScheduled = drive != Scheduled

  // A stopped system leaves no pending or deferred future, whatever name its poller took.
  val stopLeavesNoPendingFuture = pollerGone implies not(waits(drive))

  // Once the poller extension is ready, no pipe remains deferred waiting for it (property 1).
  val readyPollerDrainsDeferred = pollerReady implies (drive != Deferred and drive != DeferredReady)

  // A deferred pipe survives supervisor restarts (property 4).
  val deferredSurvivesRestart = not(deferredDroppedOnRestart)

  // Only a pending or deferred future is kept; a done or dropped one is released.
  val onlyPendingFutureIsKept = live == (if (waits(drive)) 1 else 0)

  // A future whose source completed is never released without sending its
  // result, even when no poller keeps it (#342).
  val completedNeverDropped = drive == Dropped implies not(sourceCompleted)

  // Every failure of the function restarts the actor, and none reaches the
  // behavior as a message.
  val restartsOnEveryMapFailure = and {
    starts == 1 + mapFailures + actorRestarts,
    signals.length() == mapFailures + actorRestarts,
    handled.foldl(true, (kept, message) => kept and message != MapFails),
  }

  val invariant = and {
    onlyIdleSchedulesOnWake,
    onlyScheduledRunPolls,
    wakeDuringPollIsKept,
    aDroppedRunReleases,
    aSystemStopReleases,
    aRunReleasesOnlyWhenStoppedDuringItsPoll,
    noPollerLeftScheduled,
    doneStaysDone,
    closedParkedHoldsNoRun,
    everyResultRunsOrIsDeadLettered,
    completedNeverWaits,
    completedNeverDropped,
    onlyPendingFutureIsKept,
    stopLeavesNoPendingFuture,
    readyPollerDrainsDeferred,
    deferredSurvivesRestart,
    restartsOnEveryMapFailure,
  }

  // ActorContextPipeToSelfSpec.scala:46 "handle success".
  run readySuccessTest =
    init
      .then(pipeReady(Ok))
      .expect(handled == ["ok"] and polls == 1 and live == 0 and mapRuns == 1)

  // ActorContextPipeToSelfSpec.scala:47 "handle failure".
  run readyFailureTest =
    init
      .then(pipeReady(Ko))
      .expect(handled == ["ko"] and live == 0)

  // A result completed later from outside the actor.
  run laterCompletionTest =
    init
      .then(pipePending)
      .then(wakeSpurious)
      .then(complete(Ok))
      .then(pipePending)
      .then(complete(Ko))
      .expect(handled == ["ok", "ko"] and polls == 5 and live == 0)

  // SupervisionSpec.scala:1582 "apply supervision to adapter function".
  run mapFailureRestartsTest =
    init
      .then(pipePending)
      .then(complete(MapFails))
      .then(tellMessage)
      .expect(starts == 2 and signals == ["PreRestart"] and handled == ["message"])

  run readyMapFailureRestartsTest =
    init
      .then(pipeReady(MapFails))
      .then(pipeReady(Ok))
      .expect(starts == 2 and handled == ["ok"])

  run reentrantWakeIsKeptTest =
    init
      .then(pipePending)
      .then(completeReentrant(Ok))
      .expect(handled == ["ok"] and polls == 3 and live == 0)

  run resultBehindStopIsDeadLetteredTest =
    init
      .then(pipePending)
      .then(completeBehindStop(Ok))
      .then(tellMessage)
      .expect(status == Stopped and handled == [] and mapRuns == 0 and deadLettered == 1)

  run resultAfterStopIsDeadLetteredTest =
    init
      .then(pipePending)
      .then(stopActor)
      .then(complete(MapFails))
      .expect(status == Stopped and starts == 1 and mapRuns == 0 and live == 0)

  run duplicateWakesHandOneRunOverTest =
    init
      .then(pipePending)
      .then(wakeTwice)
      .then(complete(Ok))
      .expect(handled == ["ok"] and polls == 3 and live == 0)

  run systemStopReleasesThePendingFutureTest =
    init
      .then(pipePending)
      .then(stopSystem)
      .then(wakeAfterStop)
      .expect(live == 0 and drive == Dropped and polls == 1 and handled == [] and mapRuns == 0)

  run aFuturePipedAfterTheStopIsReleasedWhereItIsPipedTest =
    init
      .then(pipePending)
      .then(stopSystem)
      .then(pipePending)
      .then(wakeAfterStop)
      .expect(live == 0 and drive == Dropped and polls == 2 and handled == [] and mapRuns == 0)

  run aStopReleasesThePendingFutureWhenThePollersNameWasTakenTest =
    init
      .then(takePollerName)
      .then(pipePending)
      .then(wakeSpurious)
      .then(stopSystem)
      .then(wakeAfterStop)
      .expect(live == 0 and drive == Dropped and polls == 2 and handled == [] and mapRuns == 0)

  run deferredPipeDeliversWithoutUnrelatedMessagesTest =
    init
      .then(pipePendingWhilePollerCreating)
      .then(pollerCreationCompletes)
      .then(complete(Ok))
      .expect(handled == ["ok"] and polls == 2 and live == 0 and mapRuns == 1)

  run deferredPipeSurvivesRestartTest =
    init
      .then(pipePendingWhilePollerCreating)
      .then(restartActor)
      .then(pollerCreationCompletes)
      .then(complete(Ok))
      .expect(starts == 2 and signals == ["PreRestart"] and handled == ["ok"] and polls == 2 and live == 0 and mapRuns == 1)

  run systemStopReleasesDeferredPipeTest =
    init
      .then(pipePendingWhilePollerCreating)
      .then(stopSystem)
      .expect(live == 0 and drive == Dropped and polls == 1 and handled == [] and mapRuns == 0)

  run deferredReadyPipeFallsBackWhenPollerCreationFailsTest =
    init
      .then(pipeReadyWhilePollerCreating)
      .then(pollerCreationFails)
      .expect(handled == ["ok"] and polls == 1 and live == 0 and mapRuns == 1 and pollerGone)

  run deferredReadyPipeDeliversWhenPollerCreationCompletesTest =
    init
      .then(pipeReadyWhilePollerCreating)
      .then(pollerCreationCompletes)
      .expect(handled == ["ok"] and polls == 1 and live == 0 and mapRuns == 1 and pollerReady)

  run systemStopDeliversTheDeferredReadyPipeTest =
    init
      .then(pipeReadyWhilePollerCreating)
      .then(stopSystem)
      .expect(handled == ["ok"] and polls == 1 and live == 0 and mapRuns == 1 and pollerGone)

  run systemStopDeadLettersDeferredReadyPipeTest =
    init
      .then(pipeReadyWhilePollerCreating)
      .then(stopSystemBehindStop)
      .expect(status == Stopped and handled == [] and polls == 1 and live == 0 and mapRuns == 0 and deadLettered == 1 and pollerGone)

  run deferredPipeAfterActorStopIsDeadLetteredTest =
    init
      .then(pipePendingWhilePollerCreating)
      .then(stopActor)
      .then(pollerCreationCompletes)
      .then(complete(Ok))
      .expect(status == Stopped and handled == [] and mapRuns == 0 and deadLettered == 1 and live == 0)

  run droppedSourceReleasesFutureTest =
    init
      .then(pipePending)
      .then(dropSource)
      .then(pipeReady(Ok))
      .expect(handled == ["ok"] and live == 0 and polls == 2)

  run droppedScheduledRunReleasesFutureTest =
    init
      .then(pipePending)
      .then(dropScheduledRun)
      .expect(status == Stopped and live == 0 and drive == Dropped and polls == 1 and handled == [] and mapRuns == 0)

  run delayedRunParkedBeforeCloseTest =
    init
      .then(pipePending)
      .then(stopSystem)
      .then(pipePending)
      .then(parkDelayedRun)
      .then(closeParkedRun)
      .expect(live == 0 and drive == Dropped and parkedClosed and parkedRuns == 0)

  run delayedRunRefusedAfterCloseTest =
    init
      .then(pipePending)
      .then(stopSystem)
      .then(pipePending)
      .then(closeParkedRun)
      .then(parkDelayedRun)
      .expect(live == 0 and drive == Dropped and parkedClosed and parkedRuns == 0)
}
