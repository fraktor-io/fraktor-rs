// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `fraktor-actor-adaptor-tokio` channel
// (`crates/fraktor-actor-adaptor-tokio/src/boundary.rs`: `TokioChannel`).
//
// Contract (`Transport<E>` + `wake_signal()`):
//   - `post` increments `pending`, sends to the unbounded queue, and raises
//     both `arrived` (for `poll_within`) and `signal` (for `wake_signal`).
//   - If the channel is closed, `post` drops the value, rolls back `pending`,
//     and does not raise `signal`.
//   - `close` is idempotent and preserves values already queued so subsequent
//     `poll` / `poll_within` calls still drain them in FIFO order.
//   - `poll_within` arms `arrived.notified()` BEFORE `take()`, so a `post`
//     racing between `take()` and parking is not lost, and re-checks `take()`
//     on timeout.
//
// Broken modes (negative controls):
//   LeakPendingOnClosedPost   : fails to decrement `pending` when `send` fails on a closed channel
//   SignalOnClosedPost        : raises `signal` even when `post` is rejected by a closed channel
//   LosePostDuringPollWithin  : fails to notify a waiter armed before `post`
//   DropQueuedOnClose         : clears queued items on `close` without draining or updating `pending`
//   DropBeforePendingRollback : drops rejected item on closed `post` before rolling back `pending`
module tokio_channel {
  type Mode =
    | Fixed
    | LeakPendingOnClosedPost
    | SignalOnClosedPost
    | LosePostDuringPollWithin
    | DropQueuedOnClose
    | DropBeforePendingRollback

  type ChannelWaiter =
    | ChIdle
    | ChArmed
    | ChParked

  type ClosedPostPhase =
    | ClosedPostIdle
    | RejectedBeforeRollback
    | RejectedAfterRollback

  type State = {
    mode: Mode,
    queue: List[int],
    pending: int,
    closed: bool,
    signalRaised: bool,
    arrivedNotified: bool,
    waiter: ChannelWaiter,
    closedPostPhase: ClosedPostPhase,
    nextItem: int,
    lastPolled: int,
    postRejectedCount: int,
    raisedOnClosedPost: bool,
    droppedBeforeRollback: bool,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      queue: List(),
      pending: 0,
      closed: false,
      signalRaised: false,
      arrivedNotified: false,
      waiter: ChIdle,
      closedPostPhase: ClosedPostIdle,
      nextItem: 1,
      lastPolled: 0,
      postRejectedCount: 0,
      raisedOnClosedPost: false,
      droppedBeforeRollback: false,
    }

  action init = initWith(Fixed)
  action initLeakPendingOnClosedPost = initWith(LeakPendingOnClosedPost)
  action initSignalOnClosedPost = initWith(SignalOnClosedPost)
  action initLosePostDuringPollWithin = initWith(LosePostDuringPollWithin)
  action initDropQueuedOnClose = initWith(DropQueuedOnClose)
  action initDropBeforePendingRollback = initWith(DropBeforePendingRollback)

  action post = all {
    s.closedPostPhase == ClosedPostIdle,
    s.nextItem <= 4,
    s.queue.length() < 3,
    if (s.closed) {
      val nextSignal =
        if (s.mode == SignalOnClosedPost) true else s.signalRaised
      val newlyRaisedOnClosed = not(s.signalRaised) and nextSignal
      s' = {
        ...s,
        pending: s.pending + 1,
        signalRaised: nextSignal,
        closedPostPhase: RejectedBeforeRollback,
        nextItem: s.nextItem + 1,
        postRejectedCount: s.postRejectedCount + 1,
        raisedOnClosedPost: s.raisedOnClosedPost or newlyRaisedOnClosed,
      }
    } else {
      val nextArrived =
        if (s.mode == LosePostDuringPollWithin and s.waiter == ChArmed) {
          s.arrivedNotified
        } else {
          s.arrivedNotified or s.waiter != ChIdle
        }
      s' = {
        ...s,
        queue: s.queue.append(s.nextItem),
        pending: s.pending + 1,
        signalRaised: true,
        arrivedNotified: nextArrived,
        nextItem: s.nextItem + 1,
      }
    }
  }

  action rollbackClosedPost = all {
    s.closedPostPhase == RejectedBeforeRollback,
    val nextPending =
      if (s.mode == LeakPendingOnClosedPost) s.pending else s.pending - 1
    s' = {
      ...s,
      pending: nextPending,
      closedPostPhase: RejectedAfterRollback,
    }
  }

  action dropRejectedItem = all {
    if (s.mode == DropBeforePendingRollback) {
      all {
        s.closedPostPhase == RejectedBeforeRollback,
        val observedUnrolledPending = s.pending > s.queue.length()
        s' = {
          ...s,
          pending: s.pending - 1,
          closedPostPhase: ClosedPostIdle,
          droppedBeforeRollback: s.droppedBeforeRollback or observedUnrolledPending,
        }
      }
    } else {
      all {
        s.closedPostPhase == RejectedAfterRollback,
        val observedUnrolledPending = s.pending > s.queue.length()
        s' = {
          ...s,
          closedPostPhase: ClosedPostIdle,
          droppedBeforeRollback: s.droppedBeforeRollback or observedUnrolledPending,
        }
      }
    }
  }

  action poll = all {
    s.closedPostPhase == ClosedPostIdle,
    if (s.queue.length() > 0) {
      s' = {
        ...s,
        lastPolled: s.queue[0],
        queue: s.queue.slice(1, s.queue.length()),
        pending: s.pending - 1,
      }
    } else {
      s' = { ...s, lastPolled: 0 }
    }
  }

  action consumeSignal = all {
    s.signalRaised,
    s' = { ...s, signalRaised: false },
  }

  action close = all {
    if (s.mode == DropQueuedOnClose) {
      s' = { ...s, closed: true, queue: List() }
    } else {
      s' = { ...s, closed: true }
    }
  }

  action beginPollWithin = all {
    s.waiter == ChIdle,
    if (s.queue.length() > 0) {
      s' = {
        ...s,
        lastPolled: s.queue[0],
        queue: s.queue.slice(1, s.queue.length()),
        pending: s.pending - 1,
        arrivedNotified: false,
        waiter: ChIdle,
      }
    } else {
      s' = { ...s, arrivedNotified: false, waiter: ChArmed }
    }
  }

  action parkPollWithin = all {
    s.waiter == ChArmed,
    if (s.arrivedNotified) {
      if (s.queue.length() > 0) {
        s' = {
          ...s,
          lastPolled: s.queue[0],
          queue: s.queue.slice(1, s.queue.length()),
          pending: s.pending - 1,
          arrivedNotified: false,
          waiter: ChIdle,
        }
      } else {
        s' = { ...s, arrivedNotified: false, waiter: ChArmed }
      }
    } else {
      s' = { ...s, waiter: ChParked }
    }
  }

  action wakePollWithin = all {
    s.waiter == ChParked,
    s.arrivedNotified,
    if (s.queue.length() > 0) {
      s' = {
        ...s,
        lastPolled: s.queue[0],
        queue: s.queue.slice(1, s.queue.length()),
        pending: s.pending - 1,
        arrivedNotified: false,
        waiter: ChIdle,
      }
    } else {
      s' = { ...s, arrivedNotified: false, waiter: ChArmed }
    }
  }

  action timeoutPollWithin = all {
    s.waiter == ChParked,
    if (s.queue.length() > 0) {
      s' = {
        ...s,
        lastPolled: s.queue[0],
        queue: s.queue.slice(1, s.queue.length()),
        pending: s.pending - 1,
        arrivedNotified: false,
        waiter: ChIdle,
      }
    } else {
      s' = { ...s, lastPolled: 0, arrivedNotified: false, waiter: ChIdle }
    }
  }

  action step = any {
    post,
    rollbackClosedPost,
    dropRejectedItem,
    poll,
    consumeSignal,
    close,
    beginPollWithin,
    parkPollWithin,
    wakePollWithin,
    timeoutPollWithin,
  }

  val pendingMatchesQueue =
    s.closedPostPhase == ClosedPostIdle implies s.pending == s.queue.length()
  val closedPostDoesNotRaiseSignal = not(s.raisedOnClosedPost)
  val parkedWithItemMustBeNotified =
    (s.waiter == ChParked and s.queue.length() > 0) implies s.arrivedNotified
  val dropOnClosedPostSeesRolledBackPending = not(s.droppedBeforeRollback)

  val invariant =
    pendingMatchesQueue
      and closedPostDoesNotRaiseSignal
      and parkedWithItemMustBeNotified
      and dropOnClosedPostSeesRolledBackPending

  run postPollFifoAndSignalTest =
    init
      .then(post)
      .then(post)
      .then(consumeSignal)
      .then(poll)
      .then(poll)
      .then(poll)
      .expect(s.pending == 0 and s.lastPolled == 0 and not(s.signalRaised) and invariant)

  run closePreservesQueuedAndRejectsNewPostTest =
    init
      .then(post)
      .then(consumeSignal)
      .then(close)
      .then(post)
      .then(rollbackClosedPost)
      .then(dropRejectedItem)
      .then(poll)
      .then(poll)
      .expect(s.closed and s.pending == 0 and s.lastPolled == 0 and not(s.droppedBeforeRollback) and invariant)

  run postToClosedEmptyChannelKeepsPendingZeroAndSignalLowTest =
    init
      .then(close)
      .then(post)
      .then(rollbackClosedPost)
      .then(dropRejectedItem)
      .expect(s.closed and s.pending == 0 and not(s.signalRaised) and not(s.droppedBeforeRollback) and invariant)

  run pollWithinReceivesPostBetweenArmAndParkTest =
    init
      .then(beginPollWithin)
      .then(post)
      .then(parkPollWithin)
      .expect(s.waiter == ChIdle and s.lastPolled == 1 and s.pending == 0 and invariant)

  run pollWithinTimesOutEmptyTest =
    init
      .then(beginPollWithin)
      .then(parkPollWithin)
      .then(timeoutPollWithin)
      .expect(s.waiter == ChIdle and s.lastPolled == 0 and s.pending == 0 and invariant)

  // Negative controls
  run leakPendingOnClosedPostViolatesInvariantTest =
    initLeakPendingOnClosedPost
      .then(close)
      .then(post)
      .then(rollbackClosedPost)
      .then(dropRejectedItem)
      .expect(s.pending == 1 and s.queue.length() == 0 and not(pendingMatchesQueue) and not(invariant))

  run signalOnClosedPostViolatesInvariantTest =
    initSignalOnClosedPost
      .then(close)
      .then(post)
      .then(rollbackClosedPost)
      .then(dropRejectedItem)
      .expect(s.signalRaised and not(closedPostDoesNotRaiseSignal) and not(invariant))

  run losePostDuringPollWithinViolatesInvariantTest =
    initLosePostDuringPollWithin
      .then(beginPollWithin)
      .then(post)
      .then(parkPollWithin)
      .expect(s.waiter == ChParked and s.queue.length() == 1 and not(parkedWithItemMustBeNotified) and not(invariant))

  run dropQueuedOnCloseViolatesInvariantTest =
    initDropQueuedOnClose
      .then(post)
      .then(close)
      .then(poll)
      .expect(s.pending == 1 and s.queue.length() == 0 and s.lastPolled == 0 and not(pendingMatchesQueue) and not(invariant))

  run dropBeforePendingRollbackViolatesInvariantTest =
    initDropBeforePendingRollback
      .then(close)
      .then(post)
      .then(dropRejectedItem)
      .expect(s.droppedBeforeRollback and not(dropOnClosedPostSeesRolledBackPending) and not(invariant))
}
