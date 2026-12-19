// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// The poller of one piped future, `PipePoller`
// (crates/fraktor-actor-typed/src/internal/context/pipe_poller.rs), whose state
// is `PipePollState` (crates/fraktor-actor-typed-domain/src/context/pipe_poll_state.rs).
//
// Rust-specific path, with no Pekko counterpart. Pekko's `pipeToSelf`
// (ActorContextImpl.scala:280-294) registers `onComplete` on a future that
// runs by itself. A Rust future runs only when it is polled, so
// `typed_pipe_to_self.qnt` abstracts this poller into its `drive` variable.
// This spec keeps the poller alone, one call of its API per action:
// - `runPending`, `runWokenDuringPoll`, `runReady`, `runStoppedDuringPoll`: a
//   run handed over (`PipedRun::run`) starts, and if it polls, the future
//   stays pending, wakes itself while it is polled, is ready, or sees the
//   system stop while it is polled.
// - `wake`: the future's waker is woken outside a poll.
// - `stop`: the system that polls the future stops.
// - `dropRun`: a run handed over is dropped without running.
// The first run is handed over with the poller (`PipePoller::new` starts in
// `Scheduled`).
//
// The three Rust-specific abnormal transitions:
// - in-flight/deferred: `stop` while a run is outstanding, and
//   `runStoppedDuringPoll`, the stop while the future is polled; the run
//   that polls releases the future when its poll ends.
// - an unexecuted `Drop`: `dropRun`, a run that never runs.
// - callback re-entrance: `runWokenDuringPoll`, a wake on the stack of the
//   poll; the poller hands another run over instead of losing the wake or
//   polling twice in one run.
module pipe_poller {
  pure val Idle = "Idle"
  pure val Scheduled = "Scheduled"
  pure val Polling = "Polling"
  pure val Notified = "Notified"
  pure val Done = "Done"

  // "Fixed", or the name of a broken poller: "BugWakeHandsOverTwice",
  // "BugLoseWakeDuringPoll", "BugStopKeepsIdleFuture" or "BugDoneRunPolls".
  // A misspelt name breaks nothing, so its negative control fails.
  pure val BUG: str = "Fixed"

  // The poller's state, as `PipePollState` names it.
  var st: str
  // The runs handed over and not yet run or dropped.
  var runs: int
  // How often the future was polled.
  var polls: int
  // Whether the poller released the future.
  var released: bool
  // How many results the future sent.
  var sent: int
  // Whether a run polled a done poller.
  var polledDone: bool
  // Whether the future was woken since its last poll started.
  var woken: bool

  // `PipePollState::on_wake`.
  pure def wakeStep(bug: str, s: str): { next: str, schedule: bool } =
    if (s == Idle) { next: Scheduled, schedule: true }
    else if (s == Scheduled) { next: Scheduled, schedule: bug == "BugWakeHandsOverTwice" }
    else if (s == Polling or s == Notified) { next: Notified, schedule: false }
    else { next: s, schedule: false }

  // `PipePollState::on_poll_start`.
  pure def pollStartStep(bug: str, s: str): { next: str, poll: bool } =
    if (s == Scheduled) { next: Polling, poll: true }
    else if (s == Done and bug == "BugDoneRunPolls") { next: Polling, poll: true }
    else { next: s, poll: false }

  // `PipePollState::on_pending_poll_end`: "again" hands another run over,
  // "release" releases the future.
  pure def pendingEndStep(bug: str, s: str): { next: str, end: str } =
    if (s == Notified) (if (bug == "BugLoseWakeDuringPoll") { next: Idle, end: "wait" } else { next: Scheduled, end: "again" })
    else if (s == Polling) { next: Idle, end: "wait" }
    else if (s == Done) { next: Done, end: "release" }
    else { next: s, end: "wait" }

  // `PipePollState::on_system_stop`.
  pure def stopStep(bug: str, s: str): { next: str, release: bool } =
    if (s == Idle) { next: Done, release: bug != "BugStopKeepsIdleFuture" }
    else if (s == Scheduled) { next: Done, release: true }
    else { next: Done, release: false }

  action init: bool = all {
    st' = Scheduled,
    runs' = 1,
    polls' = 0,
    released' = false,
    sent' = 0,
    polledDone' = false,
    woken' = false,
  }

  // A run starts (`PipePoller::run`). If it polls, `during` is what happens
  // while the future is polled: "pending", "wake", "ready" or "stop".
  action runIn(bug: str, during: str): bool = all {
    runs > 0,
    val start = pollStartStep(bug, st)
    if (not(start.poll)) all {
      st' = st,
      runs' = runs - 1,
      polls' = polls,
      released' = released,
      sent' = sent,
      polledDone' = polledDone,
      woken' = woken,
    } else {
      val mid = if (during == "wake") wakeStep(bug, start.next).next
        else if (during == "stop") stopStep(bug, start.next).next
        else start.next
      if (during == "ready") all {
        // `PipePollState::on_poll_end(true)`; the run drops the future.
        st' = Done,
        runs' = runs - 1,
        polls' = polls + 1,
        released' = true,
        sent' = sent + 1,
        polledDone' = (polledDone or st == Done),
        woken' = false,
      } else {
        val end = pendingEndStep(bug, mid)
        all {
          st' = end.next,
          runs' = runs - 1 + if (end.end == "again") 1 else 0,
          polls' = polls + 1,
          released' = (released or end.end == "release"),
          sent' = sent,
          polledDone' = (polledDone or st == Done),
          woken' = during == "wake",
        }
      }
    }
  }

  action runPending: bool = runIn(BUG, "pending")
  action runWokenDuringPoll: bool = runIn(BUG, "wake")
  action runReady: bool = runIn(BUG, "ready")
  action runStoppedDuringPoll: bool = runIn(BUG, "stop")

  // `PipePoller::wake_by_ref`.
  action wakeIn(bug: str): bool = {
    val w = wakeStep(bug, st)
    all {
      st' = w.next,
      runs' = runs + if (w.schedule) 1 else 0,
      polls' = polls,
      released' = released,
      sent' = sent,
      polledDone' = polledDone,
      woken' = true,
    }
  }

  action wake: bool = wakeIn(BUG)

  // `PipePoller::stop`.
  action stopIn(bug: str): bool = {
    val s = stopStep(bug, st)
    all {
      st' = s.next,
      runs' = runs,
      polls' = polls,
      released' = (released or s.release),
      sent' = sent,
      polledDone' = polledDone,
      woken' = woken,
    }
  }

  action stop: bool = stopIn(BUG)

  // `PipePoller::drop_run`, through `Drop for PipedRun`.
  action dropRun: bool = all {
    runs > 0,
    st' = if (st == Scheduled) Done else st,
    runs' = runs - 1,
    polls' = polls,
    released' = (released or st == Scheduled),
    sent' = sent,
    polledDone' = polledDone,
    woken' = woken,
  }

  action step: bool = any {
    runPending,
    runWokenDuringPoll,
    runReady,
    runStoppedDuringPoll,
    wake,
    stop,
    dropRun,
  }

  // --- Invariants ---

  // Only an idle poller hands a run over, so at most one run is outstanding.
  val atMostOneRunOutstanding: bool = runs <= 1

  // Between calls the poller is never `Polling` or `Notified`, an idle poller
  // has no run outstanding, a scheduled one has one, and a future woken
  // since its last poll started has a run outstanding unless the poller is
  // done: no wake is lost.
  val noWakeIsLost: bool = all {
    st != Polling,
    st != Notified,
    st == Idle implies runs == 0,
    st == Scheduled implies runs == 1,
    (woken and st != Done) implies runs >= 1,
  }

  // A done poller with no run outstanding has released the future, and the
  // future is released only once the poller is done.
  val doneReleasesTheFuture: bool = all {
    (st == Done and runs == 0) implies released,
    released implies st == Done,
  }

  // A run never polls a done poller.
  val doneIsNeverPolled: bool = not(polledDone)

  val invariant: bool = all {
    atMostOneRunOutstanding,
    noWakeIsLost,
    doneReleasesTheFuture,
    doneIsNeverPolled,
  }

  // --- Positive runs ---

  // The first poll leaves the future pending; a wake hands one run over, a
  // second wake before it runs hands nothing more, and the run's poll is
  // ready.
  run wakeHandsOverOneRunTest =
    init
      .then(runPending)
      .expect(invariant and st == Idle and runs == 0)
      .then(wake)
      .then(wake)
      .expect(invariant and st == Scheduled and runs == 1)
      .then(runReady)
      .expect(invariant and st == Done and released and sent == 1 and polls == 2)

  // A wake while the future is polled hands another run over when the poll
  // ends.
  run wakeDuringPollHandsOverAnotherRunTest =
    init
      .then(runWokenDuringPoll)
      .expect(invariant and st == Scheduled and runs == 1 and polls == 1)
      .then(runReady)
      .expect(invariant and st == Done and sent == 1 and polls == 2)

  // A stop of an idle poller releases the future; a later wake hands
  // nothing over.
  run stopReleasesAnIdleFutureTest =
    init
      .then(runPending)
      .then(stop)
      .expect(invariant and st == Done and released)
      .then(wake)
      .expect(invariant and st == Done and runs == 0 and polls == 1)

  // A stop while a run is outstanding releases the future, and the run then
  // finds the poller done and does not poll.
  run stopBeforeTheRunReleasesTheFutureTest =
    init
      .then(runPending)
      .then(wake)
      .then(stop)
      .expect(invariant and st == Done and released and runs == 1)
      .then(runPending)
      .expect(invariant and runs == 0 and polls == 1)

  // A stop while the future is polled leaves the future to the run, which
  // releases it when its poll ends.
  run stopDuringPollReleasesAtThePollEndTest =
    init
      .then(runStoppedDuringPoll)
      .expect(invariant and st == Done and released and runs == 0 and polls == 1)

  // A run dropped without running makes the poller done and releases the
  // future.
  run droppedRunReleasesTheFutureTest =
    init
      .then(runPending)
      .then(wake)
      .then(dropRun)
      .expect(invariant and st == Done and released and runs == 0)

  // --- Negative controls (broken pollers must violate `invariant`) ---

  run bugWakeHandsOverTwiceViolatesInvariantTest =
    init
      .then(runPending)
      .then(wake)
      .then(wakeIn("BugWakeHandsOverTwice"))
      .expect(not(atMostOneRunOutstanding))

  run bugLoseWakeDuringPollViolatesInvariantTest =
    init
      .then(runIn("BugLoseWakeDuringPoll", "wake"))
      .expect(not(noWakeIsLost) and st == Idle and runs == 0)

  run bugStopKeepsIdleFutureViolatesInvariantTest =
    init
      .then(runPending)
      .then(stopIn("BugStopKeepsIdleFuture"))
      .expect(not(doneReleasesTheFuture))

  run bugDoneRunPollsViolatesInvariantTest =
    init
      .then(runPending)
      .then(wake)
      .then(stop)
      .then(runIn("BugDoneRunPolls", "pending"))
      .expect(not(doneIsNeverPolled))
}
