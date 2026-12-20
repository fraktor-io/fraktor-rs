// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-pair: tokio_channel_wait.qnt
// The public contract of TokioChannel. An outstanding poll_within call
// receives a concurrent post or returns empty at its bound. The paired
// model places a post inside one call, between its empty read and its wait.
//
// Contract (`Transport<E>` + `wake_signal()`):
//   - `post` queues a value and raises the wake signal.
//   - If the channel is closed, `post` drops the value, rolls back `pending`,
//     and does not raise `signal`.
//   - `close` is idempotent and preserves values already queued so subsequent
//     `poll` / `poll_within` calls still drain them in FIFO order.
//   - A bounded poll takes a queued value even at the deadline.
//
// Broken modes (negative controls):
//   LeakPendingOnClosedPost   : fails to decrement `pending` when `send` fails on a closed channel
//   SignalOnClosedPost        : raises `signal` even when `post` is rejected by a closed channel
//   DropQueuedOnClose         : clears queued items on `close` without draining or updating `pending`
//   DropBeforePendingRollback : drops rejected item on closed `post` before rolling back `pending`
module tokio_channel {
  type Mode =
    | Fixed
    | LeakPendingOnClosedPost
    | SignalOnClosedPost
    | DropQueuedOnClose
    | DropBeforePendingRollback

  type ChannelWaiter = ChIdle | ChWaiting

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
      s' = {
        ...s,
        queue: s.queue.append(s.nextItem),
        pending: s.pending + 1,
        signalRaised: true,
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

  pure def takeForWait(st: State): State = {
    ...st,
    lastPolled: st.queue[0],
    queue: st.queue.slice(1, st.queue.length()),
    pending: st.pending - 1,
    waiter: ChIdle,
  }

  action beginPollWithin = all {
    s.waiter == ChIdle,
    if (s.queue.length() > 0) {
      s' = takeForWait(s)
    } else {
      s' = { ...s, waiter: ChWaiting }
    }
  }

  action wakePollWithin = all {
    s.waiter == ChWaiting,
    s.queue.length() > 0,
    s' = takeForWait(s),
  }

  action timeoutPollWithin = all {
    s.waiter == ChWaiting,
    if (s.queue.length() > 0) {
      s' = takeForWait(s)
    } else {
      s' = { ...s, lastPolled: 0, waiter: ChIdle }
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
    wakePollWithin,
    timeoutPollWithin,
  }

  val pendingMatchesQueue =
    s.closedPostPhase == ClosedPostIdle implies s.pending == s.queue.length()
  val closedPostDoesNotRaiseSignal = not(s.raisedOnClosedPost)
  val dropOnClosedPostSeesRolledBackPending = not(s.droppedBeforeRollback)

  val invariant =
    pendingMatchesQueue
      and closedPostDoesNotRaiseSignal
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

  run pollWithinReceivesConcurrentPostTest =
    init
      .then(beginPollWithin)
      .then(post)
      .then(wakePollWithin)
      .expect(s.waiter == ChIdle and s.lastPolled == 1 and s.pending == 0 and invariant)

  run pollWithinTimesOutEmptyTest =
    init
      .then(beginPollWithin)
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
