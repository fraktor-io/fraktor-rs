// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How a task gets from its submitter to a worker of a `ForkJoinExecutor`. Every queue has a lock of its
// own, and the pool has one more. A step below is one section under one of these locks:
//
// | spec | Rust (`crates/actor/adaptor-std/src/thread_pool/`) | lock |
// |---|---|---|
// | `submit`, `fork` | `TaskQueues::push`, which also reads the gate | the queue |
// | `summonForOutside`, `recountForOutside`, `summonForCallback` | `Shared::summon` | the pool |
// | `claimNext` | `TaskQueues::claim`, after a callback has returned | the queue |
// | `searchFails` | the same without a task | none |
// | `openLook`, `wake`, `expire` | the start of `Shared::look` | the pool, until `settleLook` |
// | `visitLane`, `visitOutside` | one round of `TaskQueues::waiting` | the pool and the queue |
// | `settleLook` | the rest of `take_or_sleep`, `replace_after_panic`, `enter_blocking` | the pool |
// | `leaveBlocking`, `close` | `exit_blocking`, `shutdown` | the pool |
//
// The gate shows the state of the pool to those who do not hold its lock. It is written only under that
// lock, at the end of a section, and a look writes its note at the beginning. A submission reads the gate
// inside the lock of its queue. So a look counts the task, or the submission finds the note of the look or
// what the look led to. No task falls between the two.
//
// A worker may take a task that its look has not counted, when that one is as old as those it has. It then
// hands on one too few. The submission of the uncounted task has found the note, so it counts all queues.
//
// Tasks from outside have even stamps, each of its own. Those of the workers have the odd stamp after the last
// one from outside, so the tasks of two workers may be equally old. Their lanes are then served in turn.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
//   (1) in-flight / deferred: a signal or a started thread that nobody has answered, a submission that waits
//       for the pool's lock, and the lane that a panic or a surplus worker leaves behind.
//   (2) shutdown / Drop before completion: `close` while tasks wait, and between a submission and its summon.
//   (3) re-entry: a callback submits to its own pool, also from inside a blocking section.
//
// Left out: a thread that the system refuses to start, a count too large for the gate (the Lean target
// `ForkJoinDecision` covers it), more than four workers, a hint that is out of date when a worker chooses its
// queue, and a submission from outside that reads the gate before the step of another thread and the clock
// after it. A search may fail at any time, which covers a hint that says that a queue is empty.
//
// The model checker writes out each definition at each use, and copies an argument to every place that reads
// it. So a state that a definition returns gets a name before the next definition takes it.
//
// The invariant is proved by induction (#3212). `init` is every pool that `start` chooses from. Beside this file,
// each `std_fork_join_handover_<part>_impl` takes one step from any arrangement that keeps the invariant, and one
// file for all of it does not finish in time. `step` is the union of the groups below, so no action is left out:
//
// | group of actions | nobody looks | a look is under way |
// |---|---|---|
// | `poolStep` | `pool` | none, each asks for `isFree` |
// | `summonStep` | `summon` | none, each asks for `isFree` |
// | `callbackStep` | `callback` | `callback_in_look` |
// | `pushStep` | `push` | `push_in_look` |
// | `visitStep` | none, each asks for a look | `callback_in_look` |
// | `settleStep` | none, it asks for a look | `settle_take` for `Take` and `Expire`, `settle_replace` for the rest |
//
// The actions from `submitAtRest` on are for the replay. Each is a run of the steps above in one order, up to
// the point where all threads rest. The replay holds a lock to bring this order about on real threads.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:39-72, actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinPoolConstants.scala:21-22
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala:60-80
// Differences: Pekko gives its tasks to the pool of the Java runtime, and its sources do not show how that
// pool hands them over. The queues, the locks, the gate, and the cap are fraktor's own.
module std_fork_join_handover_impl {
  import std_fork_join_handover_rules as contract from "../boundary/std_fork_join_handover_rules"

  // fraktor-added: four workers, so that two of them can be free while the callbacks of two others submit.
  pure val WORKERS = Set(1, 2, 3, 4)

  // fraktor-added: younger than any task, for an empty queue.
  pure val NO_TICKET = { task: 9999, stamp: 9999, lane: 0 }

  // fraktor-added: most sections under the pool's lock until all threads rest.
  pure val ROUNDS = 16

  // fraktor-added: a walk of the model submits while fewer tasks wait.
  pure val MAX_QUEUED = 6

  // fraktor-added: a walk of the replay submits while fewer tasks wait, so that the queues run empty again.
  pure val MAX_WAITING = 2

  // fraktor-added: the same for the walks in which two lanes fill up.
  pure val MAX_IN_TURN = 5

  // fraktor-added: the tasks that a walk of the replay submits before it may close the pool.
  pure val TASKS_BEFORE_CLOSE = 5

  // fraktor-added: the tasks that may wait in `init`, two for each queue. Those of the lanes are equally old,
  // between the two from outside.
  pure val ANY_TICKETS = Set(
    { task: 1, stamp: 2, lane: 0 },
    { task: 10, stamp: 4, lane: 0 },
    { task: 2, stamp: 3, lane: 1 },
    { task: 3, stamp: 3, lane: 1 },
    { task: 4, stamp: 3, lane: 2 },
    { task: 5, stamp: 3, lane: 2 },
    { task: 6, stamp: 3, lane: 3 },
    { task: 7, stamp: 3, lane: 3 },
    { task: 8, stamp: 3, lane: 4 },
    { task: 9, stamp: 3, lane: 4 },
  )

  // fraktor-added: a task that waits.
  type Ticket = {
    task: int,
    stamp: int,
    // The worker in whose lane it waits, or 0 in the queue for tasks from outside.
    lane: int,
  }

  // fraktor-added: what a submission does once its task is in the queue.
  type Call =
    | NoCall
    // It goes to the pool's lock, and there counts the tasks of its own queue.
    | OwnQueue
    // The same after it has found a look under way. It counts the tasks of all queues.
    | AllQueues

  // fraktor-added: what the thread of a worker does.
  type Phase =
    // There is no thread.
    | Gone
    // On its way to the pool's lock: a new thread, a worker whose search failed, one whose callback has
    // panicked, and one whose callback begins to block.
    | Starting
    | Searched
    | Panicked
    | Entering
    // It holds the pool's lock and goes through the queues.
    | Looking
    // Its callback runs, outside or inside a blocking section.
    | Running
    | Blocked
    | Asleep

  // fraktor-added: what a worker wants from a look at the queues.
  type Errand = Take | Expire | Replace | Block

  // fraktor-added: one worker. Its lane is the queue with its number.
  type Worker = {
    phase: Phase,
    // The task of its callback, or 0.
    task: int,
    // Whether a look has to visit the lane.
    mayHoldTasks: bool,
    // The submission of its callback that waits for the pool's lock.
    call: Call,
    streak: int,
    // Claims from its own lane in a row while other work waited.
    passedOver: int,
    // The other worker whose lane it last took a task from, or 0.
    served: int,
  }

  // fraktor-added: the look under way. Its worker is `Looking`.
  type Look = { worker: int, errand: Errand, lanes: Set[int], outside: bool, seen: int }

  // fraktor-added: how a look ends.
  type Outcome = LooksAgain | HandsOn | Claims | Leaves | Sleeps | Replaces | Blocks

  // fraktor-added: what the gate shows.
  type Gate = {
    asleep: int,
    signalled: int,
    starting: int,
    unspawned: int,
    looking: bool,
    closed: bool,
    surplus: bool,
    full: bool,
  }

  // fraktor-added: the pool, and the contract state that it has to keep.
  type State = {
    parallelism: int,
    lifo: bool,
    // Whether an idle worker ends at once. Only the replay asks for it.
    expires: bool,
    workers: int -> Worker,
    // The tasks of all queues.
    tickets: Set[Ticket],
    // The stamp of the newest task from outside.
    clock: int,
    // Submissions from outside that wait for the pool's lock, by what they count.
    outsideCalls: int,
    outsideRecounts: int,
    // Signals that nobody has answered. As many workers count as `Asleep` that are on their way.
    signalled: int,
    look: Look,
    gate: Gate,
    nextTask: int,
    refused: int,
    closed: bool,
    // Whether each worker has the same place in the real pool. Of two threads on their way either may be the
    // first, and the model lets the one with the lower number be it. Only the replay asks for it.
    placesKnown: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: `wakes_peer` of `fork_join_decision.rs`.
  pure def wakesPeer(waiting: int, asleep: int, signalled: int): bool = asleep > 0 and signalled < waiting

  // fraktor-added: `spawns_worker` of `fork_join_decision.rs`.
  pure def spawnsWorker(waiting: int, asleep: int, signalled: int, starting: int, unspawned: int): bool =
    asleep == 0 and unspawned > 0 and signalled < waiting and starting < waiting - signalled

  // fraktor-added: `prefers_local` of `fork_join_decision.rs`.
  pure def prefersLocal(own: int, foreign: int, streak: int): bool =
    own > 0 and (foreign == 0 or streak < contract::LOCAL_CLAIM_CAP)

  // fraktor-added: `next_streak` of `fork_join_decision.rs`.
  pure def nextStreak(streak: int, fromLocal: bool): int =
    if (not(fromLocal)) 0 else if (streak < contract::LOCAL_CLAIM_CAP) streak + 1 else streak

  // fraktor-added: the first worker of a set.
  pure def lowest(workers: Set[int]): int =
    if (workers.contains(1)) 1 else if (workers.contains(2)) 2 else if (workers.contains(3)) 3 else 4

  // fraktor-added: the first of `peers` after `served`, or the first of all when none is left. It is the one
  // with the smallest `turn_of` of `fork_join_decision.rs`.
  pure def nextInTurn(peers: Set[int], served: int): int = {
    val later = peers.filter(peer => peer > served)
    lowest(if (later == Set()) peers else later)
  }

  // fraktor-added: the workers in `phase`.
  pure def count(s: State, phase: Phase): int = {
    val workers = s.workers
    (if (workers.get(1).phase == phase) 1 else 0) + (if (workers.get(2).phase == phase) 1 else 0)
      + (if (workers.get(3).phase == phase) 1 else 0) + (if (workers.get(4).phase == phase) 1 else 0)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:39-58
  pure def limit(s: State): int = if (count(s, Blocked) > 0) s.parallelism + 1 else s.parallelism

  // fraktor-added: the workers with a thread.
  pure def spawned(s: State): int = WORKERS.size() - count(s, Gone)

  // fraktor-added: the pool has a worker too many, once a callback has left its blocking section.
  pure def hasSurplus(s: State): bool = spawned(s) > limit(s)

  // fraktor-added: the workers that sleep and have no signal.
  pure def asleep(s: State): int = count(s, Asleep) - s.signalled

  // fraktor-added: the workers that the pool may still start.
  pure def unspawned(s: State): int = {
    val free = limit(s) - spawned(s)
    if (free < 0) 0 else free
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:72
  pure def isFull(s: State): bool =
    spawned(s) - count(s, Starting) - count(s, Blocked) - asleep(s) >= s.parallelism

  // fraktor-added: `ForkJoinState::view`. It counts each phase once, since the rule for the gate compares two views.
  // `viewIsMadeOfItsPartsTest` ties it to `asleep`, `unspawned`, `hasSurplus` and `isFull`.
  pure def viewOf(s: State): Gate = {
    val starting = count(s, Starting)
    val inside = count(s, Blocked)
    val sleeping = count(s, Asleep) - s.signalled
    val threads = WORKERS.size() - count(s, Gone)
    val free = (if (inside > 0) s.parallelism + 1 else s.parallelism) - threads
    {
      asleep: sleeping,
      signalled: s.signalled,
      starting: starting,
      unspawned: if (free < 0) 0 else free,
      looking: false,
      closed: s.closed,
      surplus: free < 0,
      full: threads - starting - inside - sleeping >= s.parallelism,
    }
  }

  // fraktor-added: the end of a section under the pool's lock, `Shared::settle`.
  pure def published(s: State): State = { ...s, gate: viewOf(s) }

  // fraktor-added: `calls_for_worker` of `fork_join_decision.rs`.
  pure def callsForWorker(gate: Gate, waiting: int): bool = or {
    gate.looking,
    wakesPeer(waiting, gate.asleep, gate.signalled),
    spawnsWorker(waiting, gate.asleep, gate.signalled, gate.starting, gate.unspawned),
  }

  // fraktor-added: what a submission does that leaves `waiting` tasks in its queue.
  pure def callOf(gate: Gate, waiting: int): Call =
    if (not(callsForWorker(gate, waiting))) NoCall else if (gate.looking) AllQueues else OwnQueue

  // fraktor-added: the tasks in the lane `lane`, or in the outside queue.
  pure def queueOf(s: State, lane: int): Set[Ticket] = s.tickets.filter(t => t.lane == lane)

  // fraktor-added: the numbers of these tasks.
  pure def waitsIn(s: State, lane: int): Set[int] = queueOf(s, lane).map(t => t.task)

  // fraktor-added: a new task goes to the queue of `lane`, and `call` follows.
  pure def queued(s: State, lane: int, call: Call): State = {
    val clock = if (lane == 0) s.clock + 2 else s.clock
    val ticket = { task: s.nextTask, stamp: if (lane == 0) clock else clock + 1, lane: lane }
    {
      ...s,
      tickets: s.tickets.union(Set(ticket)),
      clock: clock,
      nextTask: s.nextTask + 1,
      outsideCalls: if (lane == 0 and call == OwnQueue) s.outsideCalls + 1 else s.outsideCalls,
      outsideRecounts: if (lane == 0 and call == AllQueues) s.outsideRecounts + 1 else s.outsideRecounts,
      workers: WORKERS.mapBy(w => if (w == lane) { ...s.workers.get(w), call: call } else s.workers.get(w)),
      seen: contract::accepts(s.seen, s.nextTask, s.closed),
    }
  }

  // fraktor-added: a submission reads the gate and stores its task, or is refused.
  pure def pushed(s: State, lane: int): State =
    if (s.gate.closed) { ...s, refused: s.refused + 1 }
    else {
      val gate = s.gate
      val waiting = queueOf(s, lane).size() + 1
      val call = callOf(gate, waiting)
      queued(s, lane, call)
    }

  // fraktor-added: `ForkJoinState::summon` for `waiting` tasks. A new thread takes the first free place.
  pure def summoned(s: State, waiting: int): State = {
    val gone = WORKERS.filter(w => s.workers.get(w).phase == Gone)
    val place = lowest(gone)
    val sleeping = asleep(s)
    val starting = count(s, Starting)
    val free = unspawned(s)
    val wakesOne = wakesPeer(waiting, sleeping, s.signalled)
    val startsOne = not(wakesOne) and spawnsWorker(waiting, sleeping, s.signalled, starting, free)
    {
      ...s,
      signalled: if (wakesOne) s.signalled + 1 else s.signalled,
      workers: WORKERS.mapBy(w => {
        val it = s.workers.get(w)
        { ...it, phase: if (startsOne and w == place) Starting else it.phase }
      }),
    }
  }

  // fraktor-added: a submission from outside has the pool's lock.
  pure def calledOutside(s: State, call: Call): State = {
    val waiting = if (call == AllQueues) s.tickets.size() else queueOf(s, 0).size()
    val answered = {
      ...s,
      outsideRecounts: if (call == AllQueues) s.outsideRecounts - 1 else s.outsideRecounts,
      outsideCalls: if (call == AllQueues) s.outsideCalls else s.outsideCalls - 1,
    }
    val after = summoned(answered, waiting)
    published(after)
  }

  // fraktor-added: the submission of the callback of `w` has the pool's lock.
  pure def called(s: State, w: int): State = {
    val waiting = if (s.workers.get(w).call == AllQueues) s.tickets.size() else queueOf(s, w).size()
    val answered = { ...s, workers: s.workers.setBy(w, it => { ...it, call: NoCall }) }
    val after = summoned(answered, waiting)
    published(after)
  }

  // fraktor-added: the oldest task of one queue. Their numbers are in the order of the submissions.
  pure def oldestOf(queue: Set[Ticket]): Ticket =
    queue.fold(NO_TICKET, (oldest, t) => if (t.task < oldest.task) t else oldest)

  // fraktor-added: the newest task of a queue that is not empty.
  pure def newestOf(queue: Set[Ticket]): Ticket =
    queue.fold({ ...NO_TICKET, task: 0 }, (newest, t) => if (t.task > newest.task) t else newest)

  // fraktor-added: `TaskQueues::oldest_foreign`. The oldest task outside the lane of `w`, or `NO_TICKET`.
  // Workers whose tasks are equally old take turns.
  pure def nextForeign(s: State, w: int): Ticket = {
    val outside = oldestOf(queueOf(s, 0))
    val others = s.tickets.filter(t => t.lane != 0 and t.lane != w)
    val stamp = others.fold(NO_TICKET.stamp, (least, t) => if (t.stamp < least) t.stamp else least)
    val peers = others.filter(t => t.stamp == stamp).map(t => t.lane)
    val lane = nextInTurn(peers, s.workers.get(w).served)
    val inTurn = oldestOf(queueOf(s, lane))
    if (outside.stamp < stamp or others == Set()) outside else inTurn
  }

  // fraktor-added: worker `w` takes `ticket` and runs its callback. `more`: other work waits as well.
  pure def taken(s: State, w: int, ticket: Ticket, more: bool): State = {
    val me = s.workers.get(w)
    val local = ticket.lane == w
    val passedOver = if (local and more) me.passedOver + 1 else 0
    val again = ticket.lane != 0 and ticket.lane == me.served
      and s.tickets.exists(t => t.stamp == ticket.stamp and not(Set(0, w, ticket.lane).contains(t.lane)))
    {
      ...s,
      tickets: s.tickets.filter(t => t.task != ticket.task),
      workers: s.workers.set(w, {
        phase: Running, task: ticket.task, mayHoldTasks: true, call: NoCall,
        streak: nextStreak(me.streak, local), passedOver: passedOver,
        served: if (local or ticket.lane == 0) me.served else ticket.lane,
      }),
      seen: contract::runs(s.seen, ticket.task, passedOver, again),
    }
  }

  // fraktor-added: `TaskQueues::claim` of worker `w` while tasks wait.
  pure def claimed(s: State, w: int): State = {
    val own = queueOf(s, w)
    val foreign = nextForeign(s, w)
    val more = foreign != NO_TICKET
    val waiting = own.size()
    val local = prefersLocal(waiting, if (more) 1 else 0, s.workers.get(w).streak)
    val ticket = if (not(local)) foreign else if (s.lifo) newestOf(own) else oldestOf(own)
    taken(s, w, ticket, more)
  }

  // fraktor-added: the thread of `w` moves on without a task.
  pure def moved(s: State, w: int, phase: Phase): State =
    { ...s, workers: s.workers.setBy(w, it => { ...it, phase: phase, task: 0 }) }

  // fraktor-added: `Shared::look` begins. The note at the gate leaves the rest of it as it was.
  pure def opened(s: State, w: int, errand: Errand): State = {
    ...s,
    workers: s.workers.setBy(w, it => { ...it, phase: Looking }),
    look: {
      worker: w, errand: errand, outside: false, seen: 0,
      lanes: WORKERS.filter(peer => s.workers.get(peer).mayHoldTasks),
    },
    gate: { ...s.gate, looking: true },
  }

  // fraktor-added: a sleeping worker wakes. It answers the signal, if there is one.
  pure def woken(s: State, w: int): State = {
    val answered = { ...s, signalled: if (s.signalled > 0) s.signalled - 1 else 0 }
    opened(answered, w, Take)
  }

  // fraktor-added: the look counts the tasks in the lane of `peer`.
  pure def laneVisited(s: State, peer: int): State = {
    val seen = s.look.seen + queueOf(s, peer).size()
    { ...s, look: { ...s.look, lanes: s.look.lanes.exclude(Set(peer)), seen: seen } }
  }

  // fraktor-added: the look counts the tasks from outside, after those of the lanes.
  pure def outsideVisited(s: State): State =
    { ...s, look: { ...s.look, outside: true, seen: s.look.seen + queueOf(s, 0).size() } }

  // fraktor-added: `ForkJoinState::leave`. The lane stays, and is visited while it may hold tasks.
  pure def left(s: State, w: int): State = {
    ...s,
    workers: s.workers.setBy(w, it =>
      { ...it, phase: Gone, task: 0, mayHoldTasks: it.mayHoldTasks and s.look.seen > 0 }),
  }

  // fraktor-added: `TaskQueues::end_streak` and `ForkJoinState::fall_asleep`.
  pure def slept(s: State, w: int): State = {
    ...s,
    workers: s.workers.setBy(w, it =>
      { ...it, phase: Asleep, task: 0, mayHoldTasks: false, streak: 0, passedOver: 0 }),
  }

  // fraktor-added: how a look ends. If others took every task it has seen, it begins again. A worker too many
  // ends, whether it came for a task or after a panic. A closed pool without a task keeps a panicked thread.
  pure def outcomeOf(s: State): Outcome = {
    val seen = s.look.seen
    val surplus = hasSurplus(s)
    match s.look.errand {
      | Block => Blocks
      | Replace => if (surplus) HandsOn else Replaces
      | Take =>
        if (surplus) HandsOn else if (seen > 0) { if (s.tickets == Set()) LooksAgain else Claims }
        else if (s.closed) Leaves else Sleeps
      | Expire =>
        if (surplus) HandsOn else if (seen > 0) { if (s.tickets == Set()) LooksAgain else Claims } else Leaves
    }
  }

  // fraktor-added: a worker too many ends. What it leaves behind needs another one.
  pure def handedOn(s: State): State = {
    val rest = left(s, s.look.worker)
    val after = summoned(rest, s.look.seen)
    published(after)
  }

  // fraktor-added: the worker takes a task. The others that it has seen need another worker.
  pure def claimedAndSummoned(s: State): State = {
    val rest = claimed(s, s.look.worker)
    val after = summoned(rest, s.look.seen - 1)
    published(after)
  }

  // fraktor-added: the thread of the worker ends, because it expires or the pool is closed.
  pure def ended(s: State): State = {
    val after = left(s, s.look.worker)
    published(after)
  }

  // fraktor-added: the worker finds nothing and sleeps.
  pure def fellAsleep(s: State): State = {
    val after = slept(s, s.look.worker)
    published(after)
  }

  // fraktor-added: a new thread follows a panicked one.
  pure def replaced(s: State): State = {
    val after = moved(s, s.look.worker, if (s.closed and s.look.seen == 0) Searched else Starting)
    published(after)
  }

  // fraktor-added: the end of a look for a callback that begins to block.
  pure def blocked(s: State): State = {
    val inside = { ...s, workers: s.workers.setBy(s.look.worker, it => { ...it, phase: Blocked }) }
    val after = summoned(inside, s.look.seen)
    published(after)
  }

  // fraktor-added: the look is over.
  pure def settled(s: State): State = match outcomeOf(s) {
    | LooksAgain => opened(s, s.look.worker, s.look.errand)
    | HandsOn => handedOn(s)
    | Claims => claimedAndSummoned(s)
    | Leaves => ended(s)
    | Sleeps => fellAsleep(s)
    | Replaces => replaced(s)
    | Blocks => blocked(s)
  }

  // fraktor-added: the pool closes. Every sleeping worker wakes.
  pure def closedPool(s: State): State = {
    val after = { ...s, closed: true }
    published(after)
  }

  // fraktor-added: the callback of `w` leaves its blocking section.
  pure def unblocked(s: State, w: int): State = {
    val after = { ...s, workers: s.workers.setBy(w, it => { ...it, phase: Running }) }
    published(after)
  }

  // fraktor-added: nobody holds the pool's lock.
  pure def isFree(s: State): bool = count(s, Looking) == 0

  // fraktor-added: a sleeping worker has a reason to wake.
  pure def wakes(s: State): bool = s.signalled > 0 or s.closed or hasSurplus(s)

  // fraktor-added: the thread of `w` is on its way to the pool's lock.
  pure def isComing(s: State, w: int): bool =
    Set(Starting, Searched, Panicked, Entering).contains(s.workers.get(w).phase)

  // fraktor-added: a thread is on its way to a look.
  pure def lookFollows(s: State): bool =
    WORKERS.exists(w => isComing(s, w)) or (count(s, Asleep) > 0 and wakes(s))

  // fraktor-added: the submissions that wait for the pool's lock and then count all queues.
  pure def recounts(s: State): int =
    s.outsideRecounts + WORKERS.filter(w => s.workers.get(w).call == AllQueues).size()

  // fraktor-added: no thread is on its way, and no submission waits for the pool's lock.
  pure def isResting(s: State): bool = and {
    isFree(s),
    not(lookFollows(s)),
    s.outsideCalls == 0,
    s.outsideRecounts == 0,
    WORKERS.forall(w => s.workers.get(w).call == NoCall),
  }

  // fraktor-added: what the contract sees.
  pure def sightOf(s: State): contract::Sight =
    { resting: isResting(s), waiting: s.tickets.map(t => t.task), free: asleep(s) + unspawned(s) }

  // fraktor-added: each signal has a worker to answer it.
  pure def signalsHaveSleepers(s: State): bool = 0 <= s.signalled and s.signalled <= count(s, Asleep)

  // fraktor-added: a look leaves out no lane with a task, and none whose worker has a callback that may submit.
  pure def hiddenLanesAreEmpty(s: State): bool = and {
    s.tickets.forall(t => t.lane == 0 or s.workers.get(t.lane).mayHoldTasks),
    WORKERS.forall(w => {
      val it = s.workers.get(w)
      val runs = Set(Running, Blocked, Entering).contains(it.phase) or (it.phase == Looking and s.look.errand == Block)
      runs implies it.mayHoldTasks
    }),
  }

  // fraktor-added: whoever holds no lock sees the state that the last section left behind. During a look that
  // is an older one, and the note says so.
  pure def gateIsCurrent(s: State): bool =
    if (isFree(s)) s.gate == viewOf(s)
    else s.gate.looking and s.gate.closed == s.closed and s.gate.surplus == hasSurplus(s)

  // fraktor-added: a pool that says it is full has as many workers that are neither free nor blocked. One that
  // looks counts here, because it may have come from a callback.
  pure def fullIsTrue(s: State): bool = s.gate.full implies
    WORKERS.size() - count(s, Gone) - count(s, Starting) - count(s, Blocked) >= s.parallelism

  // fraktor-added: a look misses no task. Each one in a queue that it has visited is counted, or its submission
  // counts all queues once the look is over. In its own lane the worker has counted every task.
  pure def lookMissesNoTask(s: State): bool = {
    val visited = s.tickets.filter(t => if (t.lane == 0) s.look.outside else not(s.look.lanes.contains(t.lane)))
    isFree(s) or and {
      visited.size() <= s.look.seen + recounts(s),
      visited.filter(t => t.lane == s.look.worker).size() <= s.look.seen,
    }
  }

  // fraktor-added: a task that waits beside a free worker has a look on its way, or a submission that will count
  // it. Once all threads rest, there is neither, and so no such task.
  pure def freeWorkersAreCalled(s: State): bool =
    not(isFree(s)) or lookFollows(s) or recounts(s) > 0 or asleep(s) + unspawned(s) == 0
      or s.tickets.forall(t =>
        if (t.lane == 0) s.outsideCalls > 0 else s.workers.get(t.lane).call == OwnQueue)

  // fraktor-added: only callbacks submit, one task at a time. The counters of a worker stay in step, and the look
  // has one worker, which visits the outside queue last.
  pure def isInOrder(s: State): bool = and {
    spawned(s) <= s.parallelism + 1,
    WORKERS.forall(w => {
      val it = s.workers.get(w)
      and {
        it.call == NoCall or it.phase == Running or it.phase == Blocked,
        0 <= it.passedOver and it.passedOver <= it.streak and it.streak <= contract::LOCAL_CLAIM_CAP,
        it.served != w,
        it.phase == Looking implies s.look.worker == w,
      }
    }),
    isFree(s) or and {
      s.look.seen >= 0,
      s.look.lanes.forall(w => s.workers.get(w).mayHoldTasks),
      s.look.outside implies s.look.lanes == Set(),
    },
  }

  // fraktor-added: what each step keeps beside the contract.
  pure def rulesKept(s: State): bool = and {
    signalsHaveSleepers(s),
    hiddenLanesAreEmpty(s),
    gateIsCurrent(s),
    fullIsTrue(s),
    lookMissesNoTask(s),
    freeWorkersAreCalled(s),
    isInOrder(s),
  }

  // fraktor-added: what a thread wants once it gets the pool's lock.
  pure def errandOf(phase: Phase): Errand =
    match phase {
      | Panicked => Replace
      | Entering => Block
      | _ => Take
    }

  // fraktor-added: the look has gone through all lanes.
  pure def lanesVisited(s: State): State = s.look.lanes.fold(s, (sum, peer) => laneVisited(sum, peer))

  // fraktor-added: a look from its beginning to its end, while nobody else moves.
  pure def lookedThrough(s: State): State = {
    val lanes = lanesVisited(s)
    val seen = outsideVisited(lanes)
    settled(seen)
  }

  // fraktor-added: the first thread on its way begins its look.
  pure def arrived(s: State): State = {
    val coming = WORKERS.filter(w => isComing(s, w))
    val sleepers = WORKERS.filter(w => wakes(s) and s.workers.get(w).phase == Asleep)
    val guessed = { ...s, placesKnown: s.placesKnown and coming.union(sleepers).size() == 1 }
    val first = lowest(coming)
    val sleeper = lowest(sleepers)
    val errand = errandOf(s.workers.get(first).phase)
    if (coming == Set()) woken(guessed, sleeper) else opened(guessed, first, errand)
  }

  // fraktor-added: one more section under the pool's lock, if a thread waits for it.
  pure def advanced(s: State): State = {
    val callers = WORKERS.filter(w => s.workers.get(w).call != NoCall)
    val caller = lowest(callers)
    val free = isFree(s)
    val expires = count(s, Asleep) > 0 and s.expires
    if (free and s.outsideCalls > 0) calledOutside(s, OwnQueue)
    else if (free and s.outsideRecounts > 0) calledOutside(s, AllQueues)
    else if (free and callers != Set()) called(s, caller)
    else if (not(free) or lookFollows(s) or expires) {
      val sleeper = lowest(WORKERS.filter(w => s.workers.get(w).phase == Asleep))
      val looking = if (not(free)) s else if (lookFollows(s)) arrived(s) else opened(s, sleeper, Expire)
      lookedThrough(looking)
    } else s
  }

  // fraktor-added: every thread goes on until all of them rest.
  pure def rested(s: State): State = range(0, ROUNDS).foldl(s, (now, _) => advanced(now))

  // fraktor-added: the worker whose callback runs `task`.
  pure def workerOf(s: State, task: int): int = lowest(WORKERS.filter(w => s.workers.get(w).task == task))

  // fraktor-added: whether the callback of `task` runs outside a blocking section.
  pure def isRunning(s: State, task: int): bool =
    WORKERS.exists(w => s.workers.get(w).task == task and s.workers.get(w).phase == Running)

  // fraktor-added: the tasks whose callbacks can act, or 0 when there is none.
  pure def callbacks(s: State): Set[int] = {
    val busy = WORKERS.filter(w => Set(Running, Blocked).contains(s.workers.get(w).phase))
    if (busy == Set()) Set(0) else busy.map(w => s.workers.get(w).task)
  }

  // fraktor-added: whether a walk of the replay goes on to submit. A closed pool refuses one task.
  pure def mayArrive(s: State): bool =
    s.tickets.size() < MAX_WAITING and (not(s.closed) or s.refused == 0)

  // fraktor-added: whether a new task in the lane of `w` finds none in another lane that is as old. The replay
  // has to know the places of the workers to tell which of two such lanes has its turn.
  pure def hasOwnAge(s: State, w: int): bool =
    s.tickets.forall(t => t.lane == 0 or t.lane == w or t.stamp < s.clock)

  // fraktor-added: whether it shows who gets to the pool's lock first, a worker or a submission from outside.
  // It does when the submission would start a thread that the worker makes needless.
  pure def orderShows(s: State): bool = s.gate.asleep == 0 and s.gate.unspawned > 0

  // fraktor-added: the task of the callback of `peer` is in its lane, and the look of the worker called for it has
  // passed all lanes.
  pure def countedFor(s: State, peer: int): State = {
    val first = pushed(s, peer)
    val summons = called(first, peer)
    val look = arrived(summons)
    lanesVisited(look)
  }

  // fraktor-added: a pool whose first `busy` workers run a callback each, and whose others sleep or have no
  // thread. Worker 1 has taken `streak` tasks of its own in a row. `blocks`: its callback is blocked.
  pure def poolOf(parallelism: int, busy: int, sleeping: int, streak: int, blocks: bool, lifo: bool): State = {
    val workers = WORKERS.mapBy(w => {
      phase:
        if (w == 1 and blocks) Blocked
        else if (w <= busy) Running
        else if (w <= busy + sleeping) Asleep
        else Gone,
      task: if (w <= busy) w else 0,
      mayHoldTasks: w <= busy, call: NoCall,
      streak: if (w == 1) streak else 0, passedOver: if (w == 1) streak else 0, served: 0,
    })
    val pool = {
      parallelism: parallelism, lifo: lifo, expires: false, workers: workers,
      tickets: Set(), clock: 0, outsideCalls: 0, outsideRecounts: 0, signalled: 0,
      look: { worker: 0, errand: Take, lanes: Set(), outside: false, seen: 0 },
      gate: {
        asleep: 0, signalled: 0, starting: 0, unspawned: 0,
        looking: false, closed: false, surplus: false, full: false,
      },
      nextTask: busy + 1, refused: 0, closed: false, placesKnown: true, seen: contract::initial,
    }
    published(pool)
  }

  // fraktor-added: a pool of two workers without a blocked callback, for the runs below.
  pure def startOf(busy: int, sleeping: int, streak: int, lifo: bool): State =
    poolOf(2, busy, sleeping, streak, false, lifo)

  // fraktor-added: the state becomes `s`.
  action become(s: State): bool = state' = s

  // fraktor-added: `go` takes over from any arrangement that keeps `rulesKept`, with at most two tasks in each queue
  // and two submissions of each kind from outside on their way. The proof takes one step from here. So its answer
  // holds for walks of any length within these numbers, races included. The numbers of the tasks are fixed, because
  // no rule but the order of the claims depends on them. While a look is under way the counts at the gate are those
  // of now, since every submission calls then and nobody reads them.
  //
  // `lookers`, `lanesLeft`, `ends` and `errands` are what the look may be. A proof leaves out what its actions refuse,
  // and the solver is much faster without it. A choice that breaks a rule by itself stands for the nearest one that
  // keeps it, so that a random walk finds a beginning. The choices that depend on others come last, because the
  // simulator tries those again first.
  action arrange(
    lookers: Set[int], lanesLeft: Set[Set[int]], ends: Set[bool], errands: Set[Errand], go: State => bool
  ): bool = {
    nondet lifo = Set(false, true).oneOf()
    nondet closed = Set(false, true).oneOf()
    nondet tickets = ANY_TICKETS.powerset().oneOf()
    nondet phases = WORKERS.setOfMaps(Set(Gone, Starting, Searched, Panicked, Entering, Running, Blocked, Asleep)).oneOf()
    nondet emptied = WORKERS.powerset().oneOf()
    nondet calls = WORKERS.setOfMaps(Set(NoCall, OwnQueue, AllQueues)).oneOf()
    nondet streaks = WORKERS.setOfMaps(0.to(contract::LOCAL_CLAIM_CAP)).oneOf()
    nondet passes = WORKERS.setOfMaps(0.to(contract::LOCAL_CLAIM_CAP)).oneOf()
    nondet turns = WORKERS.setOfMaps(0.to(4)).oneOf()
    nondet looker = lookers.oneOf()
    nondet errand = errands.oneOf()
    nondet unvisited = lanesLeft.oneOf()
    nondet outside = ends.oneOf()
    nondet parallelism = Set(2, 3).oneOf()
    nondet signalled = 0.to(4).oneOf()
    nondet outsideCalls = 0.to(2).oneOf()
    nondet outsideRecounts = 0.to(2).oneOf()
    nondet full = Set(false, true).oneOf()
    nondet seen = 0.to(10).oneOf()
    val workers = WORKERS.mapBy(w => {
      val phase = if (w == looker) Looking else phases.get(w)
      val runs = Set(Running, Blocked, Entering).contains(phase) or (w == looker and errand == Block)
      {
        phase: phase,
        task: 10 + w,
        mayHoldTasks: runs or not(emptied.contains(w)) or tickets.exists(t => t.lane == w),
        call: if (phase == Running or phase == Blocked) calls.get(w) else NoCall,
        streak: streaks.get(w),
        passedOver: if (passes.get(w) < streaks.get(w)) passes.get(w) else streaks.get(w),
        served: if (turns.get(w) == w) 0 else turns.get(w),
      }
    })
    val lanes = unvisited.filter(w => workers.get(w).mayHoldTasks)
    val sleepers = WORKERS.fold(0, (sum, w) => if (workers.get(w).phase == Asleep) sum + 1 else sum)
    val chosen = {
      parallelism: if (WORKERS.exists(w => workers.get(w).phase == Gone)) parallelism else 3,
      lifo: lifo, expires: false, workers: workers,
      tickets: tickets, clock: 4, outsideCalls: outsideCalls, outsideRecounts: outsideRecounts,
      signalled: if (signalled < sleepers) signalled else sleepers,
      look: { worker: looker, errand: errand, lanes: lanes, outside: outside and lanes == Set(), seen: seen },
      gate: {
        asleep: 0, signalled: 0, starting: 0, unspawned: 0,
        looking: false, closed: false, surplus: false, full: false,
      },
      nextTask: 15, refused: 0, closed: closed, placesKnown: true,
      seen: { ...contract::initial, open: tickets.map(t => t.task) },
    }
    val view = viewOf(chosen)
    val mayBeFull = fullIsTrue({ ...chosen, gate: { ...view, full: true } })
    val arrangement = {
      ...chosen,
      gate: { ...view, looking: looker != 0, full: if (looker == 0) view.full else full and mayBeFull },
    }
    all { rulesKept(arrangement), go(arrangement) }
  }

  // fraktor-added: any arrangement in which nobody holds the pool's lock. Then no rule and no action reads `look`, so one
  // value stands for all.
  action arrangeFree(go: State => bool): bool = arrange(Set(0), Set(Set()), Set(false), Set(Take), go)

  // fraktor-added: any arrangement with a look under way.
  action arrangeLook(go: State => bool): bool =
    arrange(WORKERS, WORKERS.powerset(), Set(false, true), Set(Take, Expire, Replace, Block), go)

  // fraktor-added: any arrangement with a look for one of `errands` that has gone through all queues. `settleLook`
  // asks for that.
  action arrangeSettle(errands: Set[Errand], go: State => bool): bool =
    arrange(WORKERS, Set(Set()), Set(true), errands, go)

  // fraktor-added: any arrangement, for the tests.
  action anywhere: bool = any { arrangeFree(become), arrangeLook(become) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:50-58
  action start: bool = {
    nondet parallelism = Set(2, 3).oneOf()
    nondet lifo = Set(false, true).oneOf()
    nondet expires = Set(false, true).oneOf()
    val pool = poolOf(parallelism, 0, 0, 0, false, lifo)
    state' = { ...pool, expires: expires }
  }

  // fraktor-added: the beginning of the model.
  action init: bool = start

  // fraktor-added: a task from outside goes to its queue.
  action submitFrom(s: State, go: State => bool): bool = all { s.tickets.size() < MAX_QUEUED, go(pushed(s, 0)) }

  // fraktor-added: a callback submits to its own pool.
  action forkFrom(s: State, w: int, go: State => bool): bool = all {
    s.tickets.size() < MAX_QUEUED,
    Set(Running, Blocked).contains(s.workers.get(w).phase),
    s.workers.get(w).call == NoCall,
    go(pushed(s, w)),
  }

  // fraktor-added: a submission from outside gets the pool's lock.
  action summonForOutsideFrom(s: State, go: State => bool): bool = all {
    isFree(s),
    s.outsideCalls > 0,
    go(calledOutside(s, OwnQueue)),
  }

  // fraktor-added: the same for one that has found a look under way.
  action recountForOutsideFrom(s: State, go: State => bool): bool = all {
    isFree(s),
    s.outsideRecounts > 0,
    go(calledOutside(s, AllQueues)),
  }

  // fraktor-added: the submission of a callback gets the pool's lock.
  action summonForCallbackFrom(s: State, w: int, go: State => bool): bool = all {
    isFree(s),
    s.workers.get(w).call != NoCall,
    go(called(s, w)),
  }

  // fraktor-added: a callback returns, and its worker finds the next task without the pool's lock.
  action claimNextFrom(s: State, w: int, go: State => bool): bool = all {
    s.workers.get(w).phase == Running,
    s.workers.get(w).call == NoCall,
    not(s.gate.surplus),
    s.tickets != Set(),
    go(claimed(s, w)),
  }

  // fraktor-added: a callback returns, and its worker finds no task. One may arrive meanwhile.
  action searchFailsFrom(s: State, w: int, go: State => bool): bool = all {
    s.workers.get(w).phase == Running,
    s.workers.get(w).call == NoCall,
    go(moved(s, w, Searched)),
  }

  // fraktor-added: a callback panics.
  action panicInFrom(s: State, w: int, go: State => bool): bool = all {
    s.workers.get(w).phase == Running,
    s.workers.get(w).call == NoCall,
    go(moved(s, w, Panicked)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:501-514
  action enterBlockingFrom(s: State, w: int, go: State => bool): bool = all {
    s.workers.get(w).phase == Running,
    s.workers.get(w).call == NoCall,
    go({ ...s, workers: s.workers.setBy(w, it => { ...it, phase: Entering }) }),
  }

  // fraktor-added: a callback leaves its blocking section. The pool may have a worker too many then.
  action leaveBlockingFrom(s: State, w: int, go: State => bool): bool = all {
    isFree(s),
    s.workers.get(w).phase == Blocked,
    s.workers.get(w).call == NoCall,
    go(unblocked(s, w)),
  }

  // fraktor-added: a thread that is on its way gets the pool's lock.
  action openLookFrom(s: State, w: int, go: State => bool): bool = all {
    isFree(s),
    isComing(s, w),
    go({
      val errand = errandOf(s.workers.get(w).phase)
      opened(s, w, errand)
    }),
  }

  // fraktor-added: a sleeping worker wakes for a signal, for the close, or because it is one too many.
  action wakeFrom(s: State, w: int, go: State => bool): bool = all {
    isFree(s),
    s.workers.get(w).phase == Asleep,
    wakes(s),
    go(woken(s, w)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinPoolConstants.scala:22
  action expireFrom(s: State, w: int, go: State => bool): bool = all {
    isFree(s),
    s.workers.get(w).phase == Asleep,
    not(wakes(s)),
    go(opened(s, w, Expire)),
  }

  // fraktor-added: the look takes the lock of a lane.
  action visitLaneFrom(s: State, w: int, go: State => bool): bool = all {
    not(isFree(s)),
    s.look.lanes.contains(w),
    go(laneVisited(s, w)),
  }

  // fraktor-added: the look takes the lock of the outside queue.
  action visitOutsideFrom(s: State, go: State => bool): bool = all {
    not(isFree(s)),
    s.look.lanes == Set(),
    not(s.look.outside),
    go(outsideVisited(s)),
  }

  // fraktor-added: the look is over, and the pool's lock is free again. It is `settled`, with one branch for each
  // outcome, so that the model checker takes them one by one.
  action settleLookFrom(s: State, go: State => bool): bool = all {
    not(isFree(s)),
    s.look.outside,
    any {
      all { outcomeOf(s) == LooksAgain, go(opened(s, s.look.worker, s.look.errand)) },
      all { outcomeOf(s) == HandsOn, go(handedOn(s)) },
      all { outcomeOf(s) == Claims, go(claimedAndSummoned(s)) },
      all { outcomeOf(s) == Leaves, go(ended(s)) },
      all { outcomeOf(s) == Sleeps, go(fellAsleep(s)) },
      all { outcomeOf(s) == Replaces, go(replaced(s)) },
      all { outcomeOf(s) == Blocks, go(blocked(s)) },
    },
  }

  // fraktor-added: the pool closes.
  action closeFrom(s: State, go: State => bool): bool = all { isFree(s), not(s.closed), go(closedPool(s)) }

  // fraktor-added: a thread gets the pool's lock for a look or leaves a blocking section, or the pool closes.
  action poolStep(s: State, w: int, go: State => bool): bool = any {
    leaveBlockingFrom(s, w, go),
    openLookFrom(s, w, go),
    wakeFrom(s, w, go),
    expireFrom(s, w, go),
    closeFrom(s, go),
  }

  // fraktor-added: a submission gets the pool's lock.
  action summonStep(s: State, w: int, go: State => bool): bool = any {
    summonForOutsideFrom(s, go),
    recountForOutsideFrom(s, go),
    summonForCallbackFrom(s, w, go),
  }

  // fraktor-added: a callback ends, or begins to block. It needs no lock of the pool.
  action callbackStep(s: State, w: int, go: State => bool): bool = any {
    claimNextFrom(s, w, go),
    searchFailsFrom(s, w, go),
    panicInFrom(s, w, go),
    enterBlockingFrom(s, w, go),
  }

  // fraktor-added: a task goes to a queue. It needs no lock of the pool.
  action pushStep(s: State, w: int, go: State => bool): bool = any { submitFrom(s, go), forkFrom(s, w, go) }

  // fraktor-added: the look goes on to the next queue.
  action visitStep(s: State, w: int, go: State => bool): bool = any { visitLaneFrom(s, w, go), visitOutsideFrom(s, go) }

  // fraktor-added: the look ends.
  action settleStep(s: State, go: State => bool): bool = settleLookFrom(s, go)

  // fraktor-added: the action of the model, for the runs below.
  action submit: bool = submitFrom(state, become)

  // fraktor-added: the action of the model, for the runs below.
  action fork(w: int): bool = forkFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action summonForOutside: bool = summonForOutsideFrom(state, become)

  // fraktor-added: the action of the model, for the runs below.
  action recountForOutside: bool = recountForOutsideFrom(state, become)

  // fraktor-added: the action of the model, for the runs below.
  action summonForCallback(w: int): bool = summonForCallbackFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action claimNext(w: int): bool = claimNextFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action searchFails(w: int): bool = searchFailsFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action panicIn(w: int): bool = panicInFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action enterBlocking(w: int): bool = enterBlockingFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action leaveBlocking(w: int): bool = leaveBlockingFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action openLook(w: int): bool = openLookFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action wake(w: int): bool = wakeFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action expire(w: int): bool = expireFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action visitLane(w: int): bool = visitLaneFrom(state, w, become)

  // fraktor-added: the action of the model, for the runs below.
  action visitOutside: bool = visitOutsideFrom(state, become)

  // fraktor-added: the action of the model, for the runs below.
  action settleLook: bool = settleLookFrom(state, become)

  // fraktor-added: the action of the model, for the runs below.
  action close: bool = closeFrom(state, become)

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet w = WORKERS.oneOf()
    any {
      poolStep(state, w, become),
      summonStep(state, w, become),
      callbackStep(state, w, become),
      pushStep(state, w, become),
      visitStep(state, w, become),
      settleStep(state, become),
    }
  }

  // fraktor-added: a task arrives from outside while nobody holds a lock.
  action submitAtRest: bool = all {
    mayArrive(state),
    state' = {
      val after = pushed(state, 0)
      rested(after)
    },
  }

  // fraktor-added: the same while a worker is free, so that no task waits afterwards.
  action submitToFree: bool = all {
    mayArrive(state),
    asleep(state) + unspawned(state) > 0,
    state' = {
      val after = pushed(state, 0)
      rested(after)
    },
  }

  // fraktor-added: the callback of `task` submits while nobody holds a lock.
  action forkAtRest(task: int): bool = all {
    task > 0,
    mayArrive(state),
    state.placesKnown or hasOwnAge(state, workerOf(state, task)),
    state' = {
      val w = workerOf(state, task)
      val after = pushed(state, w)
      rested(after)
    },
  }

  // fraktor-added: the same while every worker is busy, for lanes with tasks that are equally old. One worker
  // outside a blocking section keeps an empty lane, and takes from the others.
  action forkInTurn(task: int): bool = {
    val w = workerOf(state, task)
    all {
      task > 0,
      state.tickets.size() < MAX_IN_TURN,
      state.placesKnown,
      asleep(state) + unspawned(state) == 0,
      WORKERS.exclude(Set(w)).exists(o => state.workers.get(o).phase == Running and queueOf(state, o) == Set()),
      state' = {
        val after = pushed(state, w)
        rested(after)
      },
    }
  }

  // fraktor-added: the callback of `task` returns, and its worker claims a task or looks for one.
  action finish(task: int): bool = {
    val w = workerOf(state, task)
    val claims = state.tickets != Set() and not(state.gate.surplus)
    val searching = moved(state, w, Searched)
    all {
      isRunning(state, task),
      state' = if (claims) claimed(state, w) else rested(searching),
    }
  }

  // fraktor-added: the same while two other lanes have a task that is equally old.
  action finishInTurn(task: int): bool = {
    val w = workerOf(state, task)
    val ticket = nextForeign(state, w)
    all {
      isRunning(state, task),
      not(state.gate.surplus),
      queueOf(state, w) == Set(),
      ticket.lane != 0,
      state.tickets.exists(t => t.stamp == ticket.stamp and t.lane != ticket.lane),
      state' = claimed(state, w),
    }
  }

  // fraktor-added: the callback of `task` panics, and a new thread takes its place if one is needed.
  action panicAtRest(task: int): bool = all {
    isRunning(state, task),
    state' = {
      val w = workerOf(state, task)
      val after = moved(state, w, Panicked)
      rested(after)
    },
  }

  // fraktor-added: the callback of `task` begins to block, and the pool makes up for it.
  action blockAtRest(task: int): bool = {
    val w = workerOf(state, task)
    all {
      isRunning(state, task),
      state' = {
        val after = { ...state, workers: state.workers.setBy(w, it => { ...it, phase: Entering }) }
        rested(after)
      },
    }
  }

  // fraktor-added: the same while no other callback blocks, so that the rest of the workers stay.
  action blockFirst(task: int): bool = all { count(state, Blocked) == 0, blockAtRest(task) }

  // fraktor-added: the callback of `task` stops blocking, and a sleeping worker too many ends.
  action unblockAtRest(task: int): bool = {
    val w = workerOf(state, task)
    val after = unblocked(state, w)
    all { task > 0, state.workers.get(w).phase == Blocked, state' = rested(after) }
  }

  // fraktor-added: the pool closes while nobody holds a lock.
  action closeAtRest: bool = all {
    not(state.closed),
    state.nextTask > TASKS_BEFORE_CLOSE,
    state' = {
      val after = closedPool(state)
      rested(after)
    },
  }

  // fraktor-added: a task arrives after the worker of `task` has searched all queues and before its look.
  action submitBehindSearch(task: int): bool = all {
    isRunning(state, task),
    state.tickets == Set(),
    not(state.closed),
    not(state.gate.surplus),
    not(orderShows(state)),
    state' = {
      val w = workerOf(state, task)
      val searching = moved(state, w, Searched)
      val after = pushed(searching, 0)
      rested(after)
    },
  }

  // fraktor-added: a task arrives after the callback of `task` has panicked and before the look for its worker.
  action submitBehindPanic(task: int): bool = all {
    isRunning(state, task),
    state.tickets.size() < MAX_QUEUED,
    not(state.closed),
    not(orderShows(state)),
    state' = {
      val w = workerOf(state, task)
      val panicked = moved(state, w, Panicked)
      val after = pushed(panicked, 0)
      rested(after)
    },
  }

  // fraktor-added: the callback of `peer` submits after the look of another worker has passed its lane.
  action forkBehindLook(task: int, peer: int): bool = {
    val w = workerOf(state, task)
    val searching = moved(state, w, Searched)
    val look = opened(searching, w, Take)
    val passed = lanesVisited(look)
    all {
      peer > 0,
      peer != task,
      isRunning(state, task),
      state.tickets == Set(),
      not(state.closed),
      not(state.gate.surplus),
      state' = {
        val other = workerOf(state, peer)
        val after = pushed(passed, other)
        rested(after)
      },
    }
  }

  // fraktor-added: the callbacks of `peer` and `task` submit a task each, and two workers are free. The second
  // task arrives after the look for the first one has passed all lanes.
  action forkBehindCount(task: int, peer: int): bool = all {
    peer > 0,
    peer != task,
    state.tickets == Set(),
    not(state.closed),
    not(state.gate.surplus),
    asleep(state) + unspawned(state) > 1,
    state' = {
      val w = workerOf(state, task)
      val other = workerOf(state, peer)
      val counted = countedFor(state, other)
      val after = pushed(counted, w)
      rested(after)
    },
  }

  // fraktor-added: two queues get a task each before the first summon. A signal stands for one of them only.
  action submitTwice(task: int): bool = all {
    task > 0,
    state.tickets.size() < MAX_WAITING,
    not(state.closed),
    state' = {
      val w = workerOf(state, task)
      val first = pushed(state, 0)
      val both = pushed(first, w)
      rested(both)
    },
  }

  // fraktor-added: the pool closes between a submission and its summon.
  action closeBehindSubmit: bool = all {
    not(state.closed),
    state.nextTask > TASKS_BEFORE_CLOSE,
    state' = {
      val first = pushed(state, 0)
      val after = closedPool(first)
      rested(after)
    },
  }

  // fraktor-added: next-state relation of the replay.
  action replayStep: bool = {
    nondet task = callbacks(state).oneOf()
    nondet peer = callbacks(state).oneOf()
    any {
      submitAtRest,
      forkAtRest(task),
      finish(task),
      panicAtRest(task),
      blockAtRest(task),
      unblockAtRest(task),
      submitBehindSearch(task),
      submitBehindPanic(task),
      forkBehindLook(task, peer),
      forkBehindCount(task, peer),
      submitTwice(task),
      closeAtRest,
      closeBehindSubmit,
    }
  }

  // fraktor-added: the replay with little else than tasks that arrive between two steps of another thread. While
  // a callback blocks, two workers can be free beside two callbacks, which `forkBehindCount` needs.
  action replayRaceStep: bool = {
    nondet task = callbacks(state).oneOf()
    nondet peer = callbacks(state).oneOf()
    any {
      submitToFree,
      blockFirst(task),
      submitBehindSearch(task),
      submitBehindPanic(task),
      forkBehindLook(task, peer),
      forkBehindCount(task, peer),
    }
  }

  // fraktor-added: the replay with workers whose tasks are equally old.
  action replayTurnStep: bool = {
    nondet task = callbacks(state).oneOf()
    any { submitToFree, blockFirst(task), forkInTurn(task), finishInTurn(task) }
  }

  // fraktor-added: negative control. The worker of `task` sleeps right after its search has failed, without a
  // look. The task that has arrived in between waits, and its submitter saw nobody to call.
  action mutantSleepWithoutLook(task: int): bool = {
    val w = workerOf(state, task)
    val searching = moved(state, w, Searched)
    val late = pushed(searching, 0)
    val quiet = slept(late, w)
    all {
      isRunning(state, task),
      state.tickets == Set(),
      not(state.closed),
      not(state.expires),
      not(state.gate.surplus),
      late.outsideCalls == 0,
      state' = published(quiet),
    }
  }

  // fraktor-added: negative control. The callback of `peer` reads the gate before it has the lock of its lane.
  // Then a worker looks and sleeps. The callback still believes that everybody is busy, and calls nobody.
  action mutantReadGateBeforePush(task: int, peer: int): bool = {
    val w = workerOf(state, task)
    val other = workerOf(state, peer)
    val searching = moved(state, w, Searched)
    val idle = rested(searching)
    all {
      peer > 0,
      peer != task,
      isRunning(state, task),
      state.tickets == Set(),
      not(state.closed),
      not(state.expires),
      not(state.gate.surplus),
      not(callsForWorker(state.gate, 1)),
      state' = queued(idle, other, NoCall),
    }
  }

  // fraktor-added: negative control. Two queues get a task each, and one signal is sent. The worker that
  // answers takes the older task and tells nobody about the other one.
  action mutantDropHandOn(task: int): bool = {
    val w = workerOf(state, task)
    val first = pushed(state, 0)
    val both = pushed(first, w)
    val sleepers = WORKERS.filter(o => state.workers.get(o).phase == Asleep)
    all {
      task > 0,
      state.tickets == Set(),
      not(state.closed),
      sleepers != Set(),
      state.gate.asleep + state.gate.unspawned == 2,
      state' = {
        val sleeper = lowest(sleepers)
        val answered = calledOutside(both, OwnQueue)
        val summons = called(answered, w)
        val claims = claimed(summons, sleeper)
        val quiet = { ...claims, signalled: 0 }
        published(quiet)
      },
    }
  }

  // fraktor-added: negative control. The task of the callback of `task` arrives behind the look for the one of
  // `peer`, and the worker takes it. Its submission then counts its own queue only, where nothing is left.
  action mutantCountOwnQueue(task: int, peer: int): bool = {
    val w = workerOf(state, task)
    val other = workerOf(state, peer)
    val counted = countedFor(state, other)
    val behind = pushed(counted, w)
    val changed = { ...behind, workers: behind.workers.setBy(w, it => { ...it, call: OwnQueue }) }
    val short = rested(changed)
    all {
      peer > 0,
      peer != task,
      state.tickets == Set(),
      not(state.closed),
      not(state.gate.surplus),
      asleep(state) + unspawned(state) == 2,
      short.tickets != Set(),
      state' = short,
    }
  }

  // fraktor-added: negative control. The worker of `task` goes on with the lane that it has served last, though
  // one task as old waits in another lane.
  action mutantServeSameAgain(task: int): bool = {
    val w = workerOf(state, task)
    val served = state.workers.get(w).served
    val ticket = nextForeign(state, w)
    all {
      isRunning(state, task),
      not(state.gate.surplus),
      queueOf(state, w) == Set(),
      served > 0,
      ticket.lane != 0,
      ticket.lane != served,
      queueOf(state, served).exists(t => t.stamp == ticket.stamp),
      state' = {
        val same = oldestOf(queueOf(state, served))
        taken(state, w, same, true)
      },
    }
  }

  // fraktor-added: negative control. The worker of `task` stays with its own lane past the cap.
  action mutantIgnoreCap(task: int): bool = {
    val w = workerOf(state, task)
    val own = queueOf(state, w)
    all {
      isRunning(state, task),
      not(state.gate.surplus),
      state.workers.get(w).streak == contract::LOCAL_CLAIM_CAP,
      own != Set(),
      nextForeign(state, w) != NO_TICKET,
      state' = {
        val mine = if (state.lifo) newestOf(own) else oldestOf(own)
        taken(state, w, mine, true)
      },
    }
  }

  // fraktor-added: negative control. A task goes to its queue though the pool is closed.
  action mutantAcceptAfterClose: bool = all { state.closed, state' = queued(state, 0, NoCall) }

  // fraktor-added: negative control. The worker of `task` runs the oldest task and leaves it queued.
  action mutantRunTwice(task: int): bool = all {
    isRunning(state, task),
    state.tickets != Set(),
    state' = {
      val w = workerOf(state, task)
      val after = claimed(state, w)
      { ...after, tickets: state.tickets }
    },
  }

  // fraktor-added: the replay with workers that sleep without a look.
  action mutantSleepStep: bool = {
    nondet task = callbacks(state).oneOf()
    any { submitToFree, finish(task), mutantSleepWithoutLook(task) }
  }

  // fraktor-added: the replay with callbacks that read the gate too early.
  action mutantGateStep: bool = {
    nondet task = callbacks(state).oneOf()
    nondet peer = callbacks(state).oneOf()
    any { submitToFree, finish(task), mutantReadGateBeforePush(task, peer) }
  }

  // fraktor-added: the replay with workers that hand nothing on.
  action mutantHandOnStep: bool = {
    nondet task = callbacks(state).oneOf()
    any { submitToFree, finish(task), blockFirst(task), mutantDropHandOn(task) }
  }

  // fraktor-added: the replay with submissions that count one queue after a look.
  action mutantCountStep: bool = {
    nondet task = callbacks(state).oneOf()
    nondet peer = callbacks(state).oneOf()
    any { submitToFree, finish(task), blockFirst(task), mutantCountOwnQueue(task, peer) }
  }

  // fraktor-added: the replay with workers that serve one lane twice in a row.
  action mutantTurnStep: bool = {
    nondet task = callbacks(state).oneOf()
    any { submitToFree, blockFirst(task), forkInTurn(task), finishInTurn(task), mutantServeSameAgain(task) }
  }

  // fraktor-added: every promise of the contract is kept.
  val promisesKept: bool = contract::contractHolds(state.seen, sightOf(state))

  // fraktor-added: the contract and the rules of the model. One step from any arrangement keeps both.
  val invariant: bool = and {
    contract::contractHolds(state.seen, sightOf(state)),
    rulesKept(state),
  }

  // fraktor-added: every step of a replay ends with all threads at rest, and no turn depends on a guess.
  val replayInvariant: bool = and {
    invariant,
    isResting(state),
    state.placesKnown or state.tickets.forall(t => state.tickets.forall(o => o.stamp != t.stamp or o.lane == t.lane)),
  }

  // fraktor-added: the gate shows what the rules and the summons count one by one.
  run viewIsMadeOfItsPartsTest = anywhere.expect(viewOf(state) == {
    asleep: asleep(state),
    signalled: state.signalled,
    starting: count(state, Starting),
    unspawned: unspawned(state),
    looking: false,
    closed: state.closed,
    surplus: hasSurplus(state),
    full: isFull(state),
  })

  // fraktor-added: each of the pools that `start` chooses from keeps the contract and the rules.
  run everyStartKeepsTheRulesTest = start.expect(
    tuples(Set(2, 3), Set(false, true), Set(false, true)).forall(((parallelism, lifo, expires)) => {
      val pool = { ...poolOf(parallelism, 0, 0, 0, false, lifo), expires: expires }
      contract::contractHolds(pool.seen, sightOf(pool)) and rulesKept(pool)
    })
  )

  // fraktor-added: the first submission to such a pool keeps them as well.
  run startKeepsTheRulesTest = start.expect(replayInvariant).then(submitAtRest).expect(replayInvariant)

  // fraktor-added: the task arrives after the search. Its submitter calls nobody, and the look finds it.
  run taskBehindASearchIsFoundTest = (state' = startOf(2, 0, 0, false))
    .then(searchFails(1)).then(submit)
    .expect(state.outsideCalls == 0 and waitsIn(state, 0) == Set(3) and invariant)
    .then(openLook(1)).then(visitLane(1)).then(visitLane(2)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 3 and isResting(state) and invariant)

  // fraktor-added: the task arrives after the look has passed its queue. Its submitter reads the note.
  run taskBehindALookCallsTheSleeperTest = (state' = startOf(2, 0, 0, false))
    .then(searchFails(1)).then(openLook(1)).then(visitLane(1)).then(visitLane(2)).then(fork(2))
    .expect(state.workers.get(2).call == AllQueues and state.look.seen == 0 and invariant)
    .then(visitOutside).then(settleLook)
    .expect(state.gate.asleep == 1 and not(isResting(state)) and invariant)
    .then(summonForCallback(2)).then(wake(1)).then(visitLane(2)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 3 and waitsIn(state, 2) == Set() and invariant)

  // fraktor-added: two callbacks submit a task each, and two workers are free. The one called for task 3 finds
  // task 4 as well, which is as old and has its turn, and hands nothing on. The submission of task 4 makes up
  // for it.
  run uncountedTaskIsMadeUpForTest = (state' = poolOf(3, 2, 2, 0, true, false))
    .then(fork(2)).then(summonForCallback(2)).then(wake(3)).then(visitLane(1)).then(fork(1)).then(visitLane(2))
    .expect(state.look.seen == 1 and state.workers.get(1).call == AllQueues and invariant)
    .then(visitOutside).then(settleLook)
    .expect(state.workers.get(3).task == 4 and waitsIn(state, 2) == Set(3) and state.signalled == 0 and invariant)
    .then(summonForCallback(1)).expect(state.signalled == 1 and invariant)
    .then(wake(4)).then(visitLane(1)).then(visitLane(2)).then(visitLane(3)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(4).task == 3 and isResting(state) and invariant)

  // fraktor-added: two queues count on one signal. The worker that answers starts another one for the rest.
  run oneSignalServesTwoQueuesTest = (state' = startOf(1, 1, 0, false))
    .then(blockAtRest(1)).then(submit).then(fork(1)).then(summonForOutside).then(summonForCallback(1))
    .expect(state.signalled == 1 and state.gate.starting == 0 and invariant)
    .then(wake(2)).then(visitLane(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(2).task == 2 and state.gate.starting == 1 and invariant)
    .then(openLook(3)).then(visitLane(1)).then(visitLane(2)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(3).task == 3 and isResting(state) and invariant)

  // fraktor-added: the pool closes between a submission and its summon. The task still runs.
  run acceptedTaskOutlivesTheCloseTest = (state' = startOf(0, 0, 0, false))
    .then(submit).then(close).then(submit).then(summonForOutside)
    .expect(state.refused == 1 and state.gate.starting == 1 and invariant)
    .then(openLook(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 1 and invariant)
    .then(finish(1)).expect(spawned(state) == 0 and isResting(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala:64-80
  run busyWorkerYieldsToTheOutsideTest = (state' = startOf(2, 0, 0, false))
    .then(submit).then(fork(1)).then(claimNext(1)).then(fork(1)).then(claimNext(1)).then(fork(1)).then(claimNext(1))
    .expect(state.workers.get(1).task == 6 and state.workers.get(1).passedOver == 3 and invariant)
    .then(fork(1)).then(claimNext(1))
    .expect(state.workers.get(1).task == 3 and waitsIn(state, 1) == Set(7) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:488-490
  run lifoTakesTheNewestOfItsOwnTest = (state' = startOf(2, 0, 0, true))
    .then(fork(1)).then(fork(1)).then(claimNext(1)).expect(state.workers.get(1).task == 4 and invariant)
    .then(claimNext(2)).expect(state.workers.get(2).task == 3 and invariant)

  // fraktor-added: two workers submit two tasks each, and then one arrives from outside. The four are equally old
  // and older than the last one, so a third worker serves the two lanes in turn.
  run equallyOldLanesTakeTurnsTest = (state' = poolOf(3, 3, 0, 0, false, false))
    .then(fork(1)).then(fork(1)).then(fork(2)).then(fork(2)).then(submit)
    .then(claimNext(3)).expect(state.workers.get(3).task == 4 and state.workers.get(3).served == 1 and invariant)
    .then(claimNext(3)).expect(state.workers.get(3).task == 6 and state.workers.get(3).served == 2 and invariant)
    .then(claimNext(3)).expect(state.workers.get(3).task == 5 and invariant)
    .then(claimNext(3)).expect(state.workers.get(3).task == 7 and invariant)
    .then(claimNext(3)).expect(state.workers.get(3).task == 8 and state.tickets == Set() and invariant)

  // fraktor-added: the thread that follows a panicked one takes over its lane.
  run replacementTakesOverTheLaneTest = (state' = startOf(2, 0, 0, false))
    .then(fork(1)).then(panicIn(1)).then(openLook(1)).then(visitLane(1)).then(visitLane(2)).then(visitOutside)
    .then(settleLook).expect(state.workers.get(1).phase == Starting and invariant)
    .then(openLook(1)).then(visitLane(1)).then(visitLane(2)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 3 and isResting(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:501-514
  run blockedCallbackGetsASubstituteTest = (state' = startOf(2, 0, 0, false))
    .then(submitAtRest).then(blockAtRest(1))
    .expect(state.workers.get(3).task == 3 and state.gate.full and invariant)
    .then(unblockAtRest(1)).expect(state.gate.surplus and invariant)
    .then(submitAtRest).then(finish(3))
    .expect(state.workers.get(3).phase == Gone and waitsIn(state, 0) == Set(4) and invariant)

  // fraktor-added: the worker that got the signal turns out to be one too many. It hands the signal on.
  run surplusWorkerHandsOnTest = (state' = poolOf(2, 1, 2, 0, true, false))
    .then(submit).then(summonForOutside).then(leaveBlocking(1))
    .expect(state.signalled == 1 and state.gate.surplus and invariant)
    .then(wake(2)).then(visitLane(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(2).phase == Gone and state.signalled == 1 and invariant)
    .then(wake(3)).then(visitLane(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(3).task == 2 and isResting(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinPoolConstants.scala:22
  run idleWorkerEndsTest = (state' = startOf(0, 1, 0, false))
    .then(expire(1)).then(visitOutside).then(submit)
    .expect(state.outsideRecounts == 1 and invariant)
    .then(settleLook).expect(state.workers.get(1).phase == Gone and invariant)
    .then(recountForOutside).then(openLook(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 1 and isResting(state) and invariant)

  // fraktor-added: a worker that wakes only to find nothing does not fill the pool.
  run lookDoesNotFillThePoolTest = (state' = startOf(1, 1, 0, false))
    .then(close).then(wake(2)).expect(not(state.gate.full) and state.gate.looking and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepWithoutLookTest = (state' = startOf(2, 0, 0, false))
    .then(mutantSleepWithoutLook(1))
    .expect(isResting(state) and waitsIn(state, 0) == Set(3) and state.gate.asleep == 1 and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantReadGateBeforePushTest = (state' = startOf(2, 0, 0, false))
    .then(mutantReadGateBeforePush(1, 2))
    .expect(isResting(state) and waitsIn(state, 2) == Set(3) and state.gate.asleep == 1 and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantDropHandOnTest = (state' = startOf(0, 2, 0, false))
    .then(submitAtRest).then(blockAtRest(1)).then(submitAtRest).then(finish(2)).then(mutantDropHandOn(1))
    .expect(isResting(state) and waitsIn(state, 1) == Set(4) and state.gate.unspawned == 1 and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantCountOwnQueueTest = (state' = poolOf(3, 2, 2, 0, true, false))
    .then(mutantCountOwnQueue(1, 2))
    .expect(isResting(state) and waitsIn(state, 2) == Set(3) and state.gate.asleep == 1 and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantServeSameAgainTest = (state' = poolOf(3, 3, 0, 0, false, false))
    .then(fork(1)).then(fork(1)).then(fork(2)).then(claimNext(3)).then(mutantServeSameAgain(4))
    .expect(state.workers.get(3).task == 5 and state.seen.unfair and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantIgnoreCapTest = (state' = startOf(2, 0, 3, false))
    .then(submit).then(fork(1)).then(mutantIgnoreCap(1))
    .expect(state.workers.get(1).task == 4 and state.seen.starved and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantAcceptAfterCloseTest = (state' = startOf(2, 0, 0, false))
    .then(close).then(mutantAcceptAfterClose).expect(state.seen.late and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantRunTwiceTest = (state' = startOf(2, 0, 0, false))
    .then(submitAtRest).then(mutantRunTwice(1)).then(claimNext(2))
    .expect(state.seen.repeated and not(promisesKept))
}
