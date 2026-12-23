// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// How the members of a balancing team share one queue, and who wakes an idle
// member for a message that a busy one cannot take (#70, #19).
//
// Pekko v2.0.0, `actor/src/main/scala/org/apache/pekko/dispatch/`:
//   sends, asks         : `BalancingDispatcher.dispatch` (BalancingDispatcher.scala:106-109)
//   walks               : `BalancingDispatcher.teamWork` (BalancingDispatcher.scala:111-124)
//   isFull              : `LoadMetrics.atFullThrottle` (ForkJoinExecutorConfigurator.scala:72,
//                         AbstractDispatcher.scala:535). `silent` is an executor that has
//                         none (BalancingDispatcher.scala:116-119).
//   submitted, shrinks  : the threads of a `thread-pool-executor`, by its public contract. A
//                         run it is handed makes a thread while there are fewer than its size,
//                         and an idle thread ends after `keep-alive-time` (reference.conf:537,
//                         `allow-core-timeout`). `atFullThrottle` compares the active threads
//                         with those that exist, so a pool without a thread is full (0 >= 0).
//   teamwork            : `attempt-teamwork` (reference.conf:627-630)
//   joins, starts       : `MessageDispatcher.attach`, `BalancingDispatcher.register`
//                         (AbstractDispatcher.scala, BalancingDispatcher.scala:95-98)
//   leaves, closes      : `BalancingDispatcher.unregister` and `SharingMailbox.cleanUp`
//                         (BalancingDispatcher.scala:75-90, 100-104)
//   runs, system, takes, finishes, idles, looks : `Mailbox.run` (Mailbox.scala:262-300)
//
// The order of the members: here they stand in the order in which they joined.
// Pekko sorts them by identity hash (util/Helpers.scala:59-71), an order that
// means nothing and changes from run to run. The order of joining is one that
// can come out there too. Which member takes a message is not promised.
//
// Rust-specific transitions:
//   (1) in flight : a member closes while a sender asks or walks.
//   (2) a drop that never runs : none. A member that is never closed keeps a
//       weak entry in the team, which a walk skips.
//   (3) callback reentrancy : a handler that sends does so as another sender.
//
// Not here, because other models hold it: the two steps of one reservation
// (`mailbox_scheduling.qnt`), and the way of a run to its executor
// (`dispatcher_direct_run.qnt`).
//
// Known and as in Pekko: an idle member can stay beside a waiting message
// after each of these, because nobody is woken then.
//   - A member is scheduled for a message, and suspended from outside before it
//     takes one. A member that waits for its children to stop is the same case.
//   - A walk stops because every thread of the executor is active. The thread
//     of a member that leaves, or that has just ended a run, counts too. A
//     thread pool that has shrunk says so with fewer threads than its size.
//   - `attempt-teamwork` is off.
//   - A busy member returns its stash with `unstashAll`.
// A notice of a watched actor that another member takes is lost to the watcher
// as well (`balancing_notice.qnt`).
// `excused` marks this until the queue is empty or every able member is
// scheduled. The next send alone does not end it: the member it schedules
// takes the older message (`theNextSendDoesNotRepairItTest`).
//
// Broken modes (negative controls):
//   noWalk        : a sender asks only the addressee (the bug of #70)
//   noWakeOnLeave : a member that leaves wakes nobody
//   noLook        : a run ends without looking at the queue again
//   closeDrains   : a member that closes takes the shared queue with it
//   ignoresBit    : a walk hands over a member that is scheduled already
//   takesTwice    : a member takes a message and leaves it on the queue
//   joinsEarly    : a member joins before its `Create` is queued
//   skipsSuspended: a sender whose addressee is suspended does not walk
//   skipsClosed   : a sender whose addressee is closed does not walk
//   firstOnly     : a walk gives up at the first member it cannot schedule
//   takesSuspended: a suspended member takes messages
//   alwaysFull    : an executor with idle threads says that it is full
//   emptyNotFull  : a thread pool without a thread says that it is not full. It
//                   breaks no invariant, as it only wakes more members than
//                   Pekko does. The replay tells the two apart.
module balancing_team {
  pure val MEMBERS = Set(1, 2, 3)
  pure val SENDERS = Set(11, 12)
  // Whoever can be on a walk: the senders, and each member for its own stop.
  pure val WAKERS = MEMBERS.union(SENDERS)
  pure val MESSAGES = 6
  // Messages that one run takes at most (Pekko's `throughput`).
  pure val THROUGHPUT = 2
  // Threads of the executor at most, fewer than members.
  pure val THREADS = 2
  pure val EXECUTORS = Set("silent", "forkJoin", "threadPool")

  type State = {
    mode: str, teamwork: bool, executor: str,
    queue: List[int], sent: int, done: Set[int], lost: Set[int],
    team: List[int],
    // new, joined, started: a member's way into the team.
    phase: int -> str,
    created: int -> bool, closed: int -> bool, scheduled: int -> bool,
    // How often a member is suspended: each resume takes one back
    // (`Mailbox.scala:160-193`).
    suspended: int -> int,
    system: int -> List[str],
    // The runs of a member that wait for a thread, and what its thread does:
    // off, runs, handles, leaving.
    tickets: int -> int, pc: int -> str, holds: int -> int, left: int -> int,
    // The threads that have ended a run of a member and have not looked at the
    // queue again. The bit is down by then, so the next run of the member may
    // begin beside them (`Mailbox.scala:268-270`).
    looking: int -> int,
    // quiet, asks, walks: what a waker does, whom it asks, and who is left.
    wake: int -> str, target: int -> int, ahead: int -> List[int],
    // Threads that have ended a run and are not asleep yet.
    parting: int,
    // Threads that a thread pool has. It stays 0 for the other executors.
    threads: int,
    // Members scheduled for a message that have taken none since.
    hired: Set[int],
    excused: bool, stops: int, suspends: int,
  }
  var s: State

  pure def start(mode: str, teamwork: bool, executor: str): State = {
    mode: mode, teamwork: teamwork, executor: executor, queue: [], sent: 0, done: Set(), lost: Set(), team: [],
    phase: MEMBERS.mapBy(_ => "new"),
    created: MEMBERS.mapBy(_ => false), closed: MEMBERS.mapBy(_ => false),
    suspended: MEMBERS.mapBy(_ => 0), scheduled: MEMBERS.mapBy(_ => false),
    system: MEMBERS.mapBy(_ => []),
    tickets: MEMBERS.mapBy(_ => 0), pc: MEMBERS.mapBy(_ => "off"),
    holds: MEMBERS.mapBy(_ => 0), left: MEMBERS.mapBy(_ => 0), looking: MEMBERS.mapBy(_ => 0),
    wake: WAKERS.mapBy(_ => "quiet"), target: WAKERS.mapBy(_ => 0), ahead: WAKERS.mapBy(_ => []),
    parting: 0, threads: 0, hired: Set(), excused: false, stops: 0, suspends: 0,
  }

  pure def queued(t: State): Set[int] = t.queue.foldl(Set(), (seen, n) => seen.union(Set(n)))

  // --- one reservation ---
  pure def isSuspended(t: State, m: int): bool = t.suspended.get(m) > 0
  pure def hasWork(t: State, m: int): bool =
    not(t.closed.get(m)) and
      (length(t.system.get(m)) > 0 or (not(isSuspended(t, m)) and length(t.queue) > 0))
  pure def canSchedule(t: State, m: int): bool = hasWork(t, m) and not(t.scheduled.get(m))
  // A thread pool makes a thread for a run until it has all of them.
  pure def submitted(t: State): State =
    if (t.executor == "threadPool" and t.threads < THREADS) { ...t, threads: t.threads + 1 } else t
  pure def schedule(t: State, m: int): State = {
    ...submitted(t), scheduled: t.scheduled.set(m, true), tickets: t.tickets.setBy(m, n => n + 1),
    hired: if (length(t.queue) > 0 and not(isSuspended(t, m))) t.hired.union(Set(m)) else t.hired,
  }

  // --- the executor ---
  pure def activeThreads(t: State): int =
    size(MEMBERS.filter(m => t.pc.get(m) != "off")) + MEMBERS.fold(t.parting, (n, m) => n + t.looking.get(m))
  pure def isFull(t: State): bool =
    if (t.executor == "threadPool") activeThreads(t) >= t.threads and not(t.mode == "emptyNotFull" and t.threads == 0)
    else t.executor == "forkJoin" and activeThreads(t) >= THREADS
  pure def isAnyRunWaiting(t: State): bool = MEMBERS.exists(m => t.tickets.get(m) > 0)
  // An idle thread of a thread pool ends when no run comes for long enough.
  pure def canShrink(t: State): bool =
    t.executor == "threadPool" and activeThreads(t) < t.threads and not(isAnyRunWaiting(t))

  // --- into the team ---
  pure def canJoin(t: State, m: int): bool = t.phase.get(m) == "new"
  pure def join(t: State, m: int): State = {
    val joined = { ...t, phase: t.phase.set(m, "joined"), team: t.team.append(m) }
    if (t.mode == "joinsEarly") joined else { ...joined, system: t.system.set(m, ["create"]) }
  }
  pure def canBegin(t: State, m: int): bool = t.phase.get(m) == "joined"
  pure def begin(t: State, m: int): State = {
    val queued = if (t.mode == "joinsEarly") { ...t, system: t.system.setBy(m, l => l.append("create")) } else t
    val started = { ...queued, phase: t.phase.set(m, "started") }
    if (canSchedule(started, m)) schedule(started, m) else started
  }

  // --- a sender, and whoever walks the team ---
  pure def canSend(t: State, c: int, m: int): bool =
    t.wake.get(c) == "quiet" and t.sent < MESSAGES and t.phase.get(m) == "started"
  pure def send(t: State, c: int, m: int): State = {
    ...t, sent: t.sent + 1, queue: t.queue.append(t.sent + 1),
    wake: t.wake.set(c, "asks"), target: t.target.set(c, m),
  }
  pure def rest(t: State, c: int): State = { ...t, wake: t.wake.set(c, "quiet"), ahead: t.ahead.set(c, []) }
  pure def walk(t: State, c: int): State = { ...t, wake: t.wake.set(c, "walks"), ahead: t.ahead.set(c, t.team) }
  pure def ask(t: State, c: int): State = {
    val m = t.target.get(c)
    if (canSchedule(t, m)) schedule(rest(t, c), m)
    else if (t.mode == "noWalk") rest(t, c)
    else if (t.mode == "skipsSuspended" and isSuspended(t, m)) rest(t, c)
    else if (t.mode == "skipsClosed" and t.closed.get(m)) rest(t, c)
    else if (not(t.teamwork)) { ...rest(t, c), excused: true }
    else walk(t, c)
  }
  pure def pass(t: State, c: int): State = {
    val ahead = t.ahead.get(c)
    if (length(ahead) == 0 or length(t.queue) == 0) rest(t, c)
    // The mark follows the threads that are active, not the answer the walk got.
    else if (isFull(t) or t.mode == "alwaysFull") { ...rest(t, c), excused: t.excused or isFull(t) }
    else {
      val m = head(ahead)
      val free = if (t.mode == "ignoresBit") hasWork(t, m) else canSchedule(t, m)
      if (free) schedule(rest(t, c), m)
      else if (t.mode == "firstOnly") rest(t, c)
      else { ...t, ahead: t.ahead.set(c, tail(ahead)) }
    }
  }

  // --- a run ---
  pure def canRun(t: State, m: int): bool =
    t.tickets.get(m) > 0 and activeThreads(t) < (if (t.executor == "threadPool") t.threads else THREADS)
  pure def runs(t: State, m: int): State = {
    val begun = { ...t, tickets: t.tickets.setBy(m, n => n - 1) }
    // A run of a closed mailbox does nothing.
    if (t.closed.get(m)) begun
    else { ...begun, pc: t.pc.set(m, "runs"), left: t.left.set(m, THROUGHPUT) }
  }
  pure def canHandleSystem(t: State, m: int): bool = t.pc.get(m) == "runs" and length(t.system.get(m)) > 0
  pure def handleSystem(t: State, m: int): State = {
    val message = head(t.system.get(m))
    val rested = { ...t, system: t.system.setBy(m, l => tail(l)) }
    if (message == "create") { ...rested, created: t.created.set(m, true) }
    else if (message == "suspend") { ...rested, suspended: t.suspended.setBy(m, n => n + 1) }
    else if (message == "resume") { ...rested, suspended: t.suspended.setBy(m, n => if (n > 0) n - 1 else 0) }
    else {
      { ...rested, team: t.team.select(k => k != m), pc: t.pc.set(m, "leaving") }
    }
  }
  pure def canTake(t: State, m: int): bool =
    t.pc.get(m) == "runs" and length(t.system.get(m)) == 0 and
      (not(isSuspended(t, m)) or t.mode == "takesSuspended") and t.left.get(m) > 0 and length(t.queue) > 0
  pure def take(t: State, m: int): State = {
    ...t, pc: t.pc.set(m, "handles"), holds: t.holds.set(m, head(t.queue)), left: t.left.setBy(m, n => n - 1),
    queue: if (t.mode == "takesTwice") t.queue else tail(t.queue),
    hired: t.hired.exclude(Set(m)),
  }
  pure def finish(t: State, m: int, fails: bool): State = {
    ...t, pc: t.pc.set(m, "runs"), holds: t.holds.set(m, 0), done: t.done.union(Set(t.holds.get(m))),
    suspended: t.suspended.setBy(m, n => if (fails) n + 1 else n),
  }
  pure def canEnd(t: State, m: int): bool =
    t.pc.get(m) == "runs" and length(t.system.get(m)) == 0 and not(canTake(t, m))
  pure def end(t: State, m: int): State = {
    val spent = m.in(t.hired) and isSuspended(t, m) and length(t.queue) > 0
    {
      ...t, pc: t.pc.set(m, "off"), looking: t.looking.setBy(m, n => n + 1), scheduled: t.scheduled.set(m, false),
      hired: t.hired.exclude(Set(m)), excused: t.excused or spent,
    }
  }
  pure def look(t: State, m: int): State = {
    val off = { ...t, looking: t.looking.setBy(m, n => n - 1), parting: t.parting + 1 }
    if (t.mode != "noLook" and canSchedule(off, m)) schedule(off, m) else off
  }

  // --- out of the team ---
  // The member has left the team. It closes, and wakes another one.
  pure def close(t: State, m: int): State = {
    val shut = {
      ...t, closed: t.closed.set(m, true), system: t.system.set(m, []),
      pc: t.pc.set(m, "off"), parting: t.parting + 1,
    }
    val gone = if (t.mode == "closeDrains") { ...shut, queue: [], lost: t.lost.union(queued(t)) } else shut
    if (t.mode == "noWakeOnLeave") gone
    else if (not(t.teamwork)) { ...gone, excused: true }
    else walk(gone, m)
  }

  // --- from outside, by a parent ---
  pure def canPost(t: State, m: int): bool = t.phase.get(m) == "started" and not(t.closed.get(m))
  pure def post(t: State, m: int, message: str): State = {
    val posted = { ...t, system: t.system.setBy(m, l => l.append(message)) }
    if (canSchedule(posted, m)) schedule(posted, m) else posted
  }
  pure def isSuspending(t: State, m: int): bool =
    isSuspended(t, m) or length(t.system.get(m).select(x => x == "suspend")) > 0
  pure def isResuming(t: State, m: int): bool = length(t.system.get(m).select(x => x == "resume")) > 0

  // A member that could take a message and that nobody has scheduled.
  pure def isAbleAndIdle(t: State, m: int): bool = and {
    t.phase.get(m) == "started", not(t.closed.get(m)), not(isSuspended(t, m)), not(t.scheduled.get(m)),
  }
  pure def settle(t: State): State =
    { ...t, excused: t.excused and length(t.queue) > 0 and MEMBERS.exists(m => isAbleAndIdle(t, m)) }

  // Everybody is in the team, and a thread has begun the run of member 1 for
  // the first message: `ready`, a send and `gets` (`oneRunningIsReachedTest`).
  // It is written out, so that the first two steps of `quint verify` can take
  // the message and finish it.
  pure def oneRunning(teamwork: bool, executor: str): State = {
    ...start("none", teamwork, executor), queue: [1], sent: 1, team: [1, 2, 3],
    phase: MEMBERS.mapBy(_ => "started"), created: MEMBERS.mapBy(_ => true),
    scheduled: MEMBERS.mapBy(m => m == 1), pc: MEMBERS.mapBy(m => if (m == 1) "runs" else "off"),
    left: MEMBERS.mapBy(_ => THROUGHPUT), hired: Set(1), target: WAKERS.mapBy(c => if (c == 11) 1 else 0),
    threads: if (executor == "threadPool") THREADS else 0,
  }

  action emptyInit = {
    nondet teamwork = oneOf(Set(true, false))
    nondet executor = oneOf(EXECUTORS)
    s' = start("none", teamwork, executor)
  }
  action init = {
    nondet teamwork = oneOf(Set(true, false))
    nondet executor = oneOf(EXECUTORS)
    nondet running = oneOf(Set(true, false))
    s' = if (running) oneRunning(teamwork, executor) else start("none", teamwork, executor)
  }
  action startWith(mode: str): bool = s' = start(mode, true, "forkJoin")

  action joins(m: int): bool = all { canJoin(s, m), s' = settle(join(s, m)) }
  action starts(m: int): bool = all { canBegin(s, m), s' = settle(begin(s, m)) }
  action sends(c: int, m: int): bool = all { canSend(s, c, m), s' = settle(send(s, c, m)) }
  action asks(c: int): bool = all { s.wake.get(c) == "asks", s' = settle(ask(s, c)) }
  action walks(c: int): bool = all { s.wake.get(c) == "walks", s' = settle(pass(s, c)) }
  action gets(m: int): bool = all { canRun(s, m), s' = settle(runs(s, m)) }
  action system(m: int): bool = all { canHandleSystem(s, m), s' = settle(handleSystem(s, m)) }
  action takes(m: int): bool = all { canTake(s, m), s' = settle(take(s, m)) }
  action finishes(m: int, fails: bool): bool = all { s.pc.get(m) == "handles", s' = settle(finish(s, m, fails)) }
  action idles(m: int): bool = all { canEnd(s, m), s' = settle(end(s, m)) }
  action looks(m: int): bool = all { s.looking.get(m) > 0, s' = settle(look(s, m)) }
  action closes(m: int): bool = all { s.pc.get(m) == "leaving", s' = settle(close(s, m)) }
  action suspends(m: int): bool = all {
    canPost(s, m), not(isSuspending(s, m)), s.suspends < 1,
    s' = settle({ ...post(s, m, "suspend"), suspends: s.suspends + 1 }),
  }
  action resumes(m: int): bool = all { canPost(s, m), isSuspending(s, m), not(isResuming(s, m)), s' = settle(post(s, m, "resume")) }
  action stops(m: int): bool = all {
    canPost(s, m), s.stops < 2, length(s.system.get(m).select(x => x == "stop")) == 0,
    s' = settle({ ...post(s, m, "stop"), stops: s.stops + 1 }),
  }
  // A thread goes to sleep. That of a member on its walk is still active.
  action sleeps: bool = all {
    s.parting > size(MEMBERS.filter(m => s.wake.get(m) != "quiet")),
    s' = { ...s, parting: s.parting - 1 },
  }

  action shrinks: bool = all { canShrink(s), s' = { ...s, threads: s.threads - 1 } }

  action step = {
    nondet m = oneOf(MEMBERS)
    nondet c = oneOf(SENDERS)
    nondet w = oneOf(WAKERS)
    nondet fails = oneOf(Set(false, true))
    any {
      joins(m), starts(m), sends(c, m), asks(c), walks(w), gets(m), system(m), takes(m), finishes(m, fails),
      idles(m), looks(m), closes(m), suspends(m), resumes(m), stops(m), sleeps,
      shrinks,
    }
  }

  // --- what must hold ---
  pure def held(t: State): Set[int] = MEMBERS.map(m => t.holds.get(m)).exclude(Set(0))
  // Every message is in one place: on the queue, with one member, or done.
  pure def oneMemberPerMessage(t: State): bool = and {
    size(held(t)) == size(MEMBERS.filter(m => t.holds.get(m) != 0)),
    length(t.queue) == size(queued(t)),
    queued(t).intersect(held(t)) == Set(),
    queued(t).intersect(t.done) == Set(),
    held(t).intersect(t.done) == Set(),
  }
  pure def noMessageLost(t: State): bool =
    queued(t).union(held(t)).union(t.done) == 1.to(MESSAGES).filter(n => n <= t.sent)
  pure def oneRunPerMember(t: State): bool =
    MEMBERS.forall(m => t.tickets.get(m) + (if (t.pc.get(m) == "off") 0 else 1) <= 1)
  // Whoever is in the middle of a wake-up still finds the idle member: a sender
  // or a member that has left, on its walk, and a run that has lowered its bit.
  // A member that was suspended before it took its message ends its run next.
  pure def isAnyoneInTheMiddle(t: State): bool = or {
    WAKERS.exists(c => t.wake.get(c) != "quiet"),
    MEMBERS.exists(m => or {
      t.pc.get(m) == "leaving", t.looking.get(m) > 0,
      t.pc.get(m) == "runs" and isSuspended(t, m) and m.in(t.hired),
    }),
  }
  // No message waits for a busy member while another one is idle: every able
  // member is scheduled, or a scheduled one is about to take a message.
  pure def noIdleMemberBesideAStuckMessage(t: State): bool = or {
    length(t.queue) == 0,
    t.excused,
    isAnyoneInTheMiddle(t),
    MEMBERS.forall(m => not(isAbleAndIdle(t, m))),
    MEMBERS.exists(m => and {
      t.scheduled.get(m), not(t.closed.get(m)), not(isSuspended(t, m)), t.pc.get(m) != "handles",
    }),
  }
  pure def suspendedTakesNothing(t: State): bool =
    MEMBERS.forall(m => t.holds.get(m) != 0 implies not(isSuspended(t, m)))
  pure def createFirst(t: State): bool = MEMBERS.forall(m => t.holds.get(m) != 0 implies t.created.get(m))
  // A run waits only while every thread that the pool may have is busy.
  pure def aThreadForEachRun(t: State): bool = t.executor == "threadPool" implies and {
    activeThreads(t) <= t.threads, t.threads <= THREADS,
    isAnyRunWaiting(t) implies (activeThreads(t) < t.threads or t.threads == THREADS),
  }

  val invariant = and {
    oneMemberPerMessage(s), noMessageLost(s), oneRunPerMember(s), noIdleMemberBesideAStuckMessage(s), createFirst(s),
    suspendedTakesNothing(s), aThreadForEachRun(s),
  }

  // --- the steps of the replay ---
  // One call of the real code runs several steps of the model. A send wakes
  // before it returns, and a run goes on until its handler starts or it ends.
  pure def wakes(t: State, c: int): State =
    range(0, 6).foldl(t, (u, _) =>
      if (u.wake.get(c) == "asks") ask(u, c) else if (u.wake.get(c) == "walks") pass(u, c) else u)
  pure def goesOn(t: State, m: int): State = {
    val ran = range(0, 12).foldl(t, (u, _) =>
      if (u.pc.get(m) == "leaving") wakes(close(u, m), m)
      else if (u.looking.get(m) > 0) look(u, m)
      else if (canHandleSystem(u, m)) handleSystem(u, m)
      else if (canTake(u, m)) take(u, m)
      else if (canEnd(u, m)) end(u, m)
      else u)
    { ...ran, parting: 0 }
  }

  action replayJoin(m: int): bool = all { canJoin(s, m), s' = settle(begin(join(s, m), m)) }
  action replaySend(m: int): bool = all { canSend(s, 11, m), s' = settle(wakes(send(s, 11, m), 11)) }
  action replayRun(m: int): bool = all { canRun(s, m), s' = settle(goesOn(runs(s, m), m)) }
  action replayFinish(m: int, fails: bool): bool =
    all { s.pc.get(m) == "handles", s' = settle(goesOn(finish(s, m, fails), m)) }
  // Nothing is left to send. Without this step a walk could come to a state that
  // no step leaves, and quint then gives the next walk the wrong first action.
  action rests = all { s.sent == MESSAGES, s' = s }
  action replayStep = {
    nondet m = oneOf(MEMBERS)
    nondet fails = oneOf(Set(false, true))
    any {
      replayJoin(m), replaySend(m), replayRun(m), replayFinish(m, fails), suspends(m), resumes(m), stops(m),
      shrinks, rests,
    }
  }

  // Everybody is in the team and idle. Random runs from `init` spend most of
  // their messages before that, so the checks start here as well.
  pure def ready(mode: str, teamwork: bool, executor: str): State =
    range(1, 4).foldl(start(mode, teamwork, executor), (t, m) => {
      val begun = begin(join(t, m), m)
      settle(goesOn(runs(begun, m), m))
    })
  action readyIn(mode: str): bool = {
    nondet teamwork = oneOf(Set(true, false))
    nondet executor = oneOf(EXECUTORS)
    s' = ready(mode, teamwork, executor)
  }
  action readyInit = readyIn("none")
  // The starts of the negative controls of the replay. `joinsEarly` has none:
  // the replay joins and starts a member in one step.
  action readyNoWalk = readyIn("noWalk")
  action readyNoWakeOnLeave = readyIn("noWakeOnLeave")
  action readyNoLook = readyIn("noLook")
  action readyCloseDrains = readyIn("closeDrains")
  action readyIgnoresBit = readyIn("ignoresBit")
  action readyTakesTwice = readyIn("takesTwice")
  action readySkipsSuspended = readyIn("skipsSuspended")
  action readySkipsClosed = readyIn("skipsClosed")
  action readyFirstOnly = readyIn("firstOnly")
  action readyTakesSuspended = readyIn("takesSuspended")
  action readyAlwaysFull = readyIn("alwaysFull")
  action readyEmptyNotFull = readyIn("emptyNotFull")

  // --- the replay on real threads ---
  // The pool has more threads than the team has members, so it is never full,
  // and every run that waits goes on until its member handles a message or is
  // idle. At most one run waits at a time here.
  pure def quiet(t: State): State =
    range(0, 4).foldl(t, (u, _) => range(1, 4).foldl(u, (v, m) =>
      if (v.tickets.get(m) > 0 and v.pc.get(m) == "off") goesOn(runs(v, m), m) else v))
  action poolSend(m: int): bool = all { canSend(s, 11, m), s' = settle(quiet(wakes(send(s, 11, m), 11))) }
  action poolFinish(m: int): bool =
    all { s.pc.get(m) == "handles", s' = settle(quiet(goesOn(finish(s, m, false), m))) }
  action poolStop(m: int): bool = all {
    canPost(s, m), s.stops < 2, length(s.system.get(m).select(x => x == "stop")) == 0,
    s' = settle(quiet({ ...post(s, m, "stop"), stops: s.stops + 1 })),
  }
  action poolStep = {
    nondet m = oneOf(MEMBERS)
    any { poolSend(m), poolFinish(m), poolStop(m), rests }
  }
  action poolIn(mode: str, choices: Set[bool]): bool = {
    nondet teamwork = oneOf(choices)
    s' = ready(mode, teamwork, "silent")
  }
  action poolInit = poolIn("none", Set(true, false))
  action poolNoWalk = poolIn("noWalk", Set(true))
  action poolSkipsClosed = poolIn("skipsClosed", Set(true))
  action poolCloseDrains = poolIn("closeDrains", Set(true))

  run oneRunningIsReachedTest = {
    nondet teamwork = oneOf(Set(true, false))
    nondet executor = oneOf(EXECUTORS)
    (s' = ready("none", teamwork, executor)).then(replaySend(1)).then(gets(1))
      .expect(s == oneRunning(s.teamwork, s.executor) and invariant)
  }
  // Member 1 has lowered its bit and has not looked again when a sender
  // schedules it. Both of its threads are active, so the pool is full.
  run aRunBeginsBesideTheEndOfTheLastOneTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(gets(1)).then(takes(1)).then(finishes(1, false)).then(idles(1))
      .then(sends(11, 1)).then(asks(11)).then(gets(1))
      .expect(activeThreads(s) == 2 and isFull(s) and s.looking.get(1) == 1 and invariant)
      .then(looks(1)).expect(s.tickets.get(1) == 0 and activeThreads(s) == 2 and invariant)
      .then(takes(1)).expect(s.holds.get(1) == 2 and invariant)

  // A failed handler and a parent each suspend the member, so that one resume
  // leaves it suspended.
  run eachSuspendNeedsItsOwnResumeTest =
    readyInit.then(replaySend(1)).then(replayRun(1)).then(replaySend(1)).then(suspends(1)).then(replayFinish(1, true))
      .expect(s.suspended.get(1) == 2 and invariant)
      .then(resumes(1)).then(replayRun(1)).expect(s.suspended.get(1) == 1 and s.holds.get(1) == 0 and invariant)
      .then(resumes(1)).then(replayRun(1)).expect(s.suspended.get(1) == 0 and invariant)

  // --- named runs ---
  // The bug of #70: member 1 is busy, and the next message is for member 1 too.
  run idleMemberTakesTheNextMessageTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(replayRun(1)).then(replaySend(1))
      .expect(s.holds.get(1) == 1 and s.tickets.get(2) == 1 and invariant)
      .then(replayRun(2)).expect(s.holds.get(2) == 2 and invariant)
  run noWalkLeavesTheMessageTest =
    startWith("noWalk").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(replayRun(1)).then(replaySend(1))
      .expect(s.queue == [2] and not(noIdleMemberBesideAStuckMessage(s)))
  // Member 1 stops while a message waits for it, and member 2 takes it.
  run aStopLeavesTheMessageToTheTeamTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(stops(1)).then(replayRun(1))
      .expect(s.closed.get(1) and s.queue == [1] and s.tickets.get(2) == 1 and invariant)
      .then(replaySend(1)).expect(s.queue == [1, 2] and invariant)
      .then(replayRun(2)).expect(s.holds.get(2) == 1 and invariant)
  run noWakeOnLeaveTest =
    startWith("noWakeOnLeave").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(stops(1)).then(replayRun(1))
      .expect(s.queue == [1] and not(noIdleMemberBesideAStuckMessage(s)))
  run closeDrainsTest =
    startWith("closeDrains").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(stops(1)).then(replayRun(1))
      .expect(s.lost == Set(1) and not(noMessageLost(s)))
  // A message arrives after the run of member 1 has looked for the last time
  // and before it lowers its bit.
  run noLookTest =
    startWith("noLook").then(replayJoin(1)).then(gets(1)).then(system(1)).then(sends(11, 1)).then(asks(11))
      .then(walks(11)).then(walks(11)).then(takes(1)).then(finishes(1, false)).then(sends(11, 1)).then(takes(1))
      .then(finishes(1, false)).then(asks(11)).then(walks(11)).then(sends(11, 1)).then(asks(11)).then(walks(11))
      .then(walks(11)).then(idles(1)).then(looks(1))
      .expect(s.queue == [3] and not(noIdleMemberBesideAStuckMessage(s)))
  run ignoresBitTest =
    startWith("ignoresBit").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(replaySend(1)).expect(not(oneRunPerMember(s)))
  run takesTwiceTest =
    startWith("takesTwice").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(replayRun(1)).expect(not(oneMemberPerMessage(s)))
  // Member 1 is in the team before its `Create`, so a walk hands it a message.
  run joinsEarlyTest =
    startWith("joinsEarly").then(joins(2)).then(starts(2)).then(replayRun(2)).then(joins(1))
      .then(replaySend(2)).then(replayRun(2)).then(replaySend(2)).then(gets(1)).then(takes(1))
      .expect(not(createFirst(s)))
  // Everybody has stopped. The message waits for whoever joins next.
  run aLaterMemberTakesWhatTheTeamLeftTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(stops(1)).then(replayRun(1)).then(stops(2)).then(replayRun(2)).then(replaySend(1))
      .expect(s.team == [] and s.queue == [1] and invariant)
      .then(replayJoin(3)).then(replayRun(3)).expect(s.holds.get(3) == 1 and invariant)
  // As in Pekko, a suspend from outside that comes before the message is
  // taken wakes nobody. The member takes the message once it is resumed.
  run aSuspendBeforeTheTakeWakesNobodyTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(suspends(1)).then(replayRun(1))
      .expect(s.excused and s.queue == [1] and s.tickets.get(2) == 0 and invariant)
      .then(resumes(1)).then(replayRun(1)).expect(s.holds.get(1) == 1 and not(s.excused) and invariant)
  // Message 1 waits as above. The next send schedules member 2 alone, which
  // takes message 1, and message 2 waits beside member 3.
  run theNextSendDoesNotRepairItTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replayJoin(3)).then(replayRun(3)).then(replaySend(1)).then(suspends(1)).then(replayRun(1))
      .then(replaySend(2)).then(replayRun(2))
      .expect(s.holds.get(2) == 1 and s.queue == [2] and s.tickets.get(3) == 0 and s.excused and invariant)
      .then(replayFinish(2, false)).expect(s.holds.get(2) == 2 and not(s.excused) and invariant)
  // Both threads are busy, so nobody wakes member 3.
  run aFullExecutorWakesNobodyTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replayJoin(3)).then(replayRun(3)).then(replaySend(1)).then(replayRun(1)).then(replaySend(2))
      .then(replayRun(2)).then(replaySend(1))
      .expect(s.queue == [3] and s.tickets.get(3) == 0 and s.excused and invariant)
      .then(replayFinish(1, false)).expect(s.holds.get(1) == 3 and invariant)
  run anExecutorWithoutMetricsWakesTheThirdTest =
    (s' = start("none", true, "silent")).then(replayJoin(1)).then(replayJoin(2)).then(replayJoin(3))
      .then(replayRun(1)).then(replayRun(2)).then(replayRun(3)).then(replaySend(1)).then(replayRun(1))
      .then(replaySend(2)).then(replayRun(2)).then(replaySend(1))
      .expect(s.queue == [3] and s.tickets.get(3) == 1 and invariant)
  // A thread pool that has been quiet has no thread, and 0 active threads are
  // as many as it has. Everybody is idle, and the message still waits.
  run aThreadPoolWithoutAThreadIsFullTest =
    (s' = start("none", true, "threadPool")).then(replayJoin(1)).then(replayJoin(2)).then(replayJoin(3))
      .then(replayRun(1)).then(replayRun(2)).then(replayRun(3)).then(stops(1)).then(replayRun(1))
      .then(shrinks).then(shrinks).expect(s.threads == 0).then(replaySend(1))
      .expect(s.queue == [1] and not(isAnyRunWaiting(s)) and s.excused and invariant)
      .then(replaySend(2)).expect(s.threads == 1 and s.tickets.get(2) == 1 and invariant)
      .then(replayRun(2)).expect(s.holds.get(2) == 1 and s.queue == [2] and invariant)
  run emptyNotFullTest =
    (s' = start("emptyNotFull", true, "threadPool")).then(replayJoin(1)).then(replayJoin(2)).then(replayJoin(3))
      .then(replayRun(1)).then(replayRun(2)).then(replayRun(3)).then(stops(1)).then(replayRun(1))
      .then(shrinks).then(shrinks).expect(s.threads == 0).then(replaySend(1))
      .expect(s.queue == [1] and s.tickets.get(2) == 1 and not(s.excused))
  // Its one thread is busy, so it is full, although it may have two.
  run aShrunkThreadPoolIsFullTest =
    (s' = start("none", true, "threadPool")).then(replayJoin(1)).then(replayJoin(2)).then(replayJoin(3))
      .then(replayRun(1)).then(replayRun(2)).then(replayRun(3)).then(shrinks).then(shrinks).then(replaySend(1))
      .then(replayRun(1)).then(replaySend(1))
      .expect(s.threads == 1 and s.queue == [2] and not(isAnyRunWaiting(s)) and s.excused and invariant)
      .then(replayFinish(1, false)).expect(s.holds.get(1) == 2 and invariant)
  // With two threads, one of them idle, the same send wakes member 2.
  run aThreadPoolWithAnIdleThreadWakesAnotherTest =
    (s' = start("none", true, "threadPool")).then(replayJoin(1)).then(replayJoin(2)).then(replayJoin(3))
      .then(replayRun(1)).then(replayRun(2)).then(replayRun(3)).then(replaySend(1)).then(replayRun(1))
      .then(replaySend(1)).expect(s.threads == 2 and s.tickets.get(2) == 1 and invariant)
  run withoutTeamworkNobodyElseIsWokenTest =
    (s' = start("none", false, "forkJoin")).then(replayJoin(1)).then(replayJoin(2)).then(replayJoin(3))
      .then(replayRun(1)).then(replayRun(2)).then(replayRun(3)).then(replaySend(1)).then(replayRun(1))
      .then(replaySend(1)).expect(s.queue == [2] and s.tickets.get(2) == 0 and s.excused and invariant)
      .then(replayFinish(1, false)).expect(s.holds.get(1) == 2 and invariant)
  run skipsSuspendedTest =
    startWith("skipsSuspended").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(suspends(1)).then(replayRun(1)).then(replaySend(1))
      .expect(not(noIdleMemberBesideAStuckMessage(s)))
  run aSuspendedAddresseeLeavesTheMessageToTheTeamTest =
    startWith("none").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(suspends(1)).then(replayRun(1)).then(replaySend(1))
      .expect(s.tickets.get(2) == 1 and invariant)
  run skipsClosedTest =
    startWith("skipsClosed").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(stops(1)).then(replayRun(1)).then(replaySend(1))
      .expect(not(noIdleMemberBesideAStuckMessage(s)))
  run firstOnlyTest =
    startWith("firstOnly").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(replayRun(1)).then(replaySend(1))
      .expect(not(noIdleMemberBesideAStuckMessage(s)))
  run alwaysFullTest =
    startWith("alwaysFull").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(replayRun(1)).then(replaySend(1))
      .expect(not(s.excused) and not(noIdleMemberBesideAStuckMessage(s)))
  run takesSuspendedTest =
    startWith("takesSuspended").then(replayJoin(1)).then(replayJoin(2)).then(replayRun(1)).then(replayRun(2))
      .then(replaySend(1)).then(suspends(1)).then(replayRun(1))
      .expect(not(suspendedTakesNothing(s)))
}
