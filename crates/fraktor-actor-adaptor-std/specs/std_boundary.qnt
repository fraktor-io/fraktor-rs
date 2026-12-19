// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification for `ChannelBoundary`
// (`crates/fraktor-actor-adaptor-std/src/boundary.rs`) and the wake signal it
// hands out, `CondvarSignal` (`crates/fraktor-actor-adaptor-std/src/condvar/signal.rs`)
// (#2176).
//
// Contract (from the ports `Transport` and `WakeSignal`):
//   - `post` queues a value while the boundary is open and raises the wake
//     signal; a closed boundary drops the value.
//   - `poll` takes the oldest value if one waits; `pollWithin` waits for one.
//   - `hasPending` tells whether a value was posted and not yet taken.
//   - `close` stops new values; the values already queued can still be taken.
//   - `notify` raises the signal; a raise before the wait is not lost, and a
//     wait lowers it.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : the pending count and the raised flag outlive
//       the call that set them until a taker or a waiter consumes them.
//   (2) shutdown before completion : `close` while values are queued.
//   (3) re-entry : a value dropped by a closed `post` posts again from its
//       `Drop`, on the same boundary.
//
// Broken modes (negative controls):
//   CountClosedPost  : (1) a closed post still raises the pending count
//   LoseEarlyNotify  : (1) a raise with no waiter is lost
//   CloseDropsQueued : (2) `close` drops the values already queued
//   DropInsideLock   : (3) the closed post drops its value while it holds the
//                      boundary's lock, so the re-entrant post deadlocks
module std_boundary {
  type Mode =
    | Fixed
    | CountClosedPost
    | LoseEarlyNotify
    | CloseDropsQueued
    | DropInsideLock

  type PollPhase =
    | PollIdle
    | PollWaiting
    | PollTook(int)

  type SleepPhase =
    | SleepIdle
    | SleepWaiting
    | SleepWoke

  type Reentry =
    | NoReentry
    | ReentryDone
    | ReentryDeadlocked

  type State = {
    mode: Mode,
    open: bool,
    queue: List[int],
    pending: int,
    next: int,
    raised: bool,
    pendingRaise: bool,
    wakes: int,
    poller: PollPhase,
    sleeper: SleepPhase,
    accepted: Set[int],
    acceptedAtClose: Set[int],
    dropped: Set[int],
    lastPolled: int,
    reentry: Reentry,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      open: true,
      queue: List(),
      pending: 0,
      next: 0,
      raised: false,
      pendingRaise: false,
      wakes: 0,
      poller: PollIdle,
      sleeper: SleepIdle,
      accepted: Set(),
      acceptedAtClose: Set(),
      dropped: Set(),
      lastPolled: 0,
      reentry: NoReentry,
    }

  action init = initWith(Fixed)
  action initCountClosedPost = initWith(CountClosedPost)
  action initLoseEarlyNotify = initWith(LoseEarlyNotify)
  action initCloseDropsQueued = initWith(CloseDropsQueued)
  action initDropInsideLock = initWith(DropInsideLock)

  // Raising the wake signal: a waiting sleeper wakes and lowers it; with no
  // sleeper waiting, the raise stays pending until the next wait takes it.
  def raise(st: State): State =
    if (st.sleeper == SleepWaiting)
      { ...st, sleeper: SleepWoke, raised: false, pendingRaise: false, wakes: st.wakes + 1 }
    else if (st.mode == LoseEarlyNotify)
      { ...st, pendingRaise: true }
    else
      { ...st, raised: true, pendingRaise: true }

  // A value arriving at an open boundary: a waiting poller takes it at once.
  def arrive(st: State, v: int): State =
    val queued = { ...st, accepted: st.accepted.union(Set(v)) }
    if (st.poller == PollWaiting)
      raise({ ...queued, poller: PollTook(v) })
    else
      raise({ ...queued, queue: st.queue.append(v), pending: st.pending + 1 })

  action post = all {
    s.next < 3,
    val v = s.next + 1
    val counted = { ...s, next: v }
    if (s.open)
      s' = arrive(counted, v)
    else if (s.mode == CountClosedPost)
      s' = { ...counted, dropped: s.dropped.union(Set(v)), pending: s.pending + 1 }
    else
      s' = { ...counted, dropped: s.dropped.union(Set(v)) },
  }

  // A closed post whose value posts another value from its `Drop`.
  action postReentrant = all {
    not(s.open),
    s.next < 2,
    s.reentry == NoReentry,
    val v = s.next + 1
    if (s.mode == DropInsideLock)
      s' = { ...s, next: v + 1, reentry: ReentryDeadlocked }
    else
      s' = { ...s, next: v + 1, reentry: ReentryDone, dropped: s.dropped.union(Set(v, v + 1)) },
  }

  action poll = all {
    s.poller != PollWaiting,
    if (s.queue.length() > 0)
      s' = { ...s, lastPolled: s.queue[0], queue: s.queue.tail(), pending: s.pending - 1 }
    else
      s' = { ...s, lastPolled: 0 },
  }

  action pollWithin = all {
    s.poller == PollIdle,
    if (s.queue.length() > 0)
      s' = { ...s, poller: PollTook(s.queue[0]), queue: s.queue.tail(), pending: s.pending - 1 }
    else
      s' = { ...s, poller: PollWaiting },
  }

  action close = all {
    s.open,
    if (s.mode == CloseDropsQueued)
      s' = { ...s, open: false, acceptedAtClose: s.accepted, queue: List(), pending: 0,
             dropped: s.dropped.union(s.queue.foldl(Set(), (acc, e) => acc.union(Set(e)))) }
    else
      s' = { ...s, open: false, acceptedAtClose: s.accepted },
  }

  action notify = s' = raise(s)

  action sleep = all {
    s.sleeper != SleepWaiting,
    s.wakes < 3,
    if (s.raised)
      s' = { ...s, sleeper: SleepWoke, raised: false, pendingRaise: false, wakes: s.wakes + 1 }
    else
      s' = { ...s, sleeper: SleepWaiting },
  }

  action idle = s' = s

  action step = any {
    post,
    postReentrant,
    poll,
    pollWithin,
    close,
    notify,
    sleep,
    idle,
  }

  // (1) the pending count is the number of values waiting to be taken.
  val pendingMatchesQueue =
    s.pending == s.queue.length()
  // (1) a raise no wait has taken yet is never lost: it is still raised.
  val raiseIsNotLost =
    s.pendingRaise implies s.raised
  // (2) a value the boundary accepted is never dropped by it.
  val acceptedIsNeverDropped =
    s.accepted.intersect(s.dropped) == Set()
  // (3) a re-entrant post from a dropped value completes.
  val reentryCompletes =
    s.reentry != ReentryDeadlocked
  // (2) a closed boundary accepts no new value; the queued ones stay takeable.
  val noValueAfterClose =
    not(s.open) implies s.accepted == s.acceptedAtClose

  val invariant =
    pendingMatchesQueue
      and raiseIsNotLost
      and acceptedIsNeverDropped
      and reentryCompletes
      and noValueAfterClose

  run postThenPollKeepsOrderTest =
    initWith(Fixed)
      .then(post)
      .then(post)
      .then(poll)
      .then(poll)
      .then(poll)
      .expect(s.lastPolled == 0 and s.pending == 0 and invariant)

  run waitingPollerTakesPostTest =
    initWith(Fixed)
      .then(pollWithin)
      .then(post)
      .expect(s.poller == PollTook(1) and s.pending == 0 and invariant)

  run notifyBeforeSleepIsKeptTest =
    initWith(Fixed)
      .then(notify)
      .then(sleep)
      .expect(s.sleeper == SleepWoke and not(s.raised) and invariant)

  run eachWaitTakesItsOwnNotifyTest =
    initWith(Fixed)
      .then(notify)
      .then(sleep)
      .then(notify)
      .then(sleep)
      .expect(s.sleeper == SleepWoke and s.wakes == 2 and not(s.raised) and invariant)

  run postWakesSleeperTest =
    initWith(Fixed)
      .then(sleep)
      .then(post)
      .expect(s.sleeper == SleepWoke and s.pending == 1 and invariant)

  run closeKeepsQueuedValuesTest =
    initWith(Fixed)
      .then(post)
      .then(close)
      .then(post)
      .then(poll)
      .expect(s.lastPolled == 1 and s.dropped == Set(2) and s.pending == 0 and invariant)

  run postToClosedEmptyBoundaryIsDroppedTest =
    initWith(Fixed)
      .then(close)
      .then(post)
      .expect(s.dropped == Set(1) and s.pending == 0 and s.accepted == Set() and invariant)

  run reentrantDropOnClosedPostTest =
    initWith(Fixed)
      .then(close)
      .then(postReentrant)
      .expect(s.reentry == ReentryDone and s.dropped == Set(1, 2) and invariant)

  // Negative controls
  run countClosedPostViolatesInvariantTest =
    initWith(CountClosedPost)
      .then(close)
      .then(post)
      .expect(s.pending == 1 and not(pendingMatchesQueue) and not(invariant))

  run loseEarlyNotifyViolatesInvariantTest =
    initWith(LoseEarlyNotify)
      .then(notify)
      .then(sleep)
      .expect(s.sleeper == SleepWaiting and not(raiseIsNotLost) and not(invariant))

  run closeDropsQueuedViolatesInvariantTest =
    initWith(CloseDropsQueued)
      .then(post)
      .then(close)
      .expect(s.dropped == Set(1) and not(acceptedIsNeverDropped) and not(invariant))

  run dropInsideLockViolatesInvariantTest =
    initWith(DropInsideLock)
      .then(close)
      .then(postReentrant)
      .expect(s.reentry == ReentryDeadlocked and not(reentryCompletes) and not(invariant))
}
