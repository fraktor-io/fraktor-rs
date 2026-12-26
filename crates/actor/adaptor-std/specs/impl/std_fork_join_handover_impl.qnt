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
// | `summonForOutside`, `summonForCallback` | `Shared::summon` | the pool |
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
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1):
//   (1) in-flight / deferred: a signal or a started thread that nobody has answered, a submission that waits
//       for the pool's lock, and the lane that a panic or a surplus worker leaves behind.
//   (2) shutdown / Drop before completion: `close` while tasks wait, and between a submission and its summon.
//   (3) re-entry: a callback submits to its own pool, also from inside a blocking section.
//
// Left out: a thread that the system refuses to start, a count too large for the gate, more than three
// workers, and a hint that is out of date when a worker chooses its queue. A search may fail at any time,
// which covers a hint that says that a queue is empty. Tasks that two workers submit between two tasks from
// outside count as equally old in the executor, which then serves the workers in turn. The model takes them
// in the order of the submissions.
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

  // fraktor-added: three workers, so that a callback can find two others asleep.
  pure val WORKERS = Set(1, 2, 3)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:50-58
  pure val PARALLELISM = 2

  // fraktor-added: bound of the tasks in one run of the model.
  pure val MAX_TASKS = 9

  // fraktor-added: more than any task, for an empty queue.
  pure val NO_TASK = 99

  // fraktor-added: most sections under the pool's lock until all threads rest.
  pure val ROUNDS = 12

  // fraktor-added: a walk of the replay submits while fewer tasks wait, so that the queues run empty again.
  pure val MAX_WAITING = 2

  // fraktor-added: the tasks that a walk of the replay submits before it may close the pool.
  pure val TASKS_BEFORE_CLOSE = 5

  // fraktor-added: where a submission comes from. It decides the queue.
  type Origin = Outside | Callback(int)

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

  // fraktor-added: one worker with its queue, the lane.
  type Worker = {
    phase: Phase,
    // The task of its callback, or 0.
    task: int,
    lane: List[int],
    // Whether a look has to visit the lane.
    mayHoldTasks: bool,
    // Whether the submission of its callback waits for the pool's lock.
    calls: bool,
    streak: int,
    // Claims from its own lane in a row while other work waited.
    passedOver: int,
  }

  // fraktor-added: the look under way. Its worker is `Looking`.
  type Look = { worker: int, errand: Errand, lanes: Set[int], outside: bool, seen: int }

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
    lifo: bool,
    // Whether an idle worker ends at once. Only the replay asks for it.
    expires: bool,
    workers: int -> Worker,
    outside: List[int],
    // Submissions from outside that wait for the pool's lock.
    outsideCalls: int,
    // Signals that nobody has answered. As many workers count as `Asleep` that are on their way.
    signalled: int,
    look: Look,
    gate: Gate,
    next: int,
    // The newest task from outside, or 0. Later tasks of two workers are equally old in the executor.
    newestOutside: int,
    refused: int,
    closed: bool,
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

  // fraktor-added: the workers in `phase`.
  pure def count(s: State, phase: Phase): int = WORKERS.filter(w => s.workers.get(w).phase == phase).size()

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:39-58
  pure def limit(s: State): int = if (count(s, Blocked) > 0) PARALLELISM + 1 else PARALLELISM

  // fraktor-added: the workers with a thread.
  pure def spawned(s: State): int = WORKERS.size() - count(s, Gone)

  // fraktor-added: the pool has a worker too many, once a callback has left its blocking section.
  pure def hasSurplus(s: State): bool = spawned(s) > limit(s)

  // fraktor-added: the workers that sleep and have no signal.
  pure def asleep(s: State): int = count(s, Asleep) - s.signalled

  // fraktor-added: the workers that the pool may still start.
  pure def unspawned(s: State): int = if (hasSurplus(s)) 0 else limit(s) - spawned(s)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:72
  pure def isFull(s: State): bool =
    spawned(s) - count(s, Starting) - count(s, Blocked) - asleep(s) >= PARALLELISM

  // fraktor-added: `ForkJoinState::view`.
  pure def viewOf(s: State): Gate = {
    asleep: asleep(s),
    signalled: s.signalled,
    starting: count(s, Starting),
    unspawned: unspawned(s),
    looking: false,
    closed: s.closed,
    surplus: hasSurplus(s),
    full: isFull(s),
  }

  // fraktor-added: the end of a section under the pool's lock, `Shared::settle`.
  pure def published(s: State): State = { ...s, gate: viewOf(s) }

  // fraktor-added: `PoolView::calls_for_worker`.
  pure def callsForWorker(gate: Gate, waiting: int): bool = or {
    gate.looking,
    wakesPeer(waiting, gate.asleep, gate.signalled),
    spawnsWorker(waiting, gate.asleep, gate.signalled, gate.starting, gate.unspawned),
  }

  // fraktor-added: `task` goes to the queue of `origin`. `called`: its submitter goes on to the pool's lock.
  pure def queued(s: State, origin: Origin, called: bool): State = {
    val accepted = { ...s, next: s.next + 1, seen: contract::accepts(s.seen, s.next, s.closed) }
    match origin {
      | Outside => {
        ...accepted,
        outside: s.outside.append(s.next),
        outsideCalls: s.outsideCalls + (if (called) 1 else 0),
        newestOutside: s.next,
      }
      | Callback(w) => {
        ...accepted,
        workers: s.workers.setBy(w, it => { ...it, lane: it.lane.append(s.next), calls: called }),
      }
    }
  }

  // fraktor-added: the tasks in the queue of `origin`.
  pure def waitingIn(s: State, origin: Origin): int =
    match origin {
      | Outside => s.outside.length()
      | Callback(w) => s.workers.get(w).lane.length()
    }

  // fraktor-added: a submission reads the gate and stores its task, or is refused.
  pure def pushed(s: State, origin: Origin): State =
    if (s.gate.closed) { ...s, refused: s.refused + 1 }
    else queued(s, origin, callsForWorker(s.gate, waitingIn(s, origin) + 1))

  // fraktor-added: `ForkJoinState::summon` for `waiting` tasks. A new thread takes the first free place.
  pure def summoned(s: State, waiting: int): State = {
    val gone = WORKERS.filter(w => s.workers.get(w).phase == Gone)
    val place = if (gone.contains(1)) 1 else if (gone.contains(2)) 2 else 3
    if (wakesPeer(waiting, asleep(s), s.signalled)) { ...s, signalled: s.signalled + 1 }
    else if (spawnsWorker(waiting, asleep(s), s.signalled, count(s, Starting), unspawned(s)))
      { ...s, workers: s.workers.setBy(place, it => { ...it, phase: Starting }) }
    else s
  }

  // fraktor-added: the submission of `origin` has the pool's lock.
  pure def called(s: State, origin: Origin): State = {
    val answered = match origin {
      | Outside => { ...s, outsideCalls: s.outsideCalls - 1 }
      | Callback(w) => { ...s, workers: s.workers.setBy(w, it => { ...it, calls: false }) }
    }
    val found = summoned(answered, waitingIn(s, origin))
    published(found)
  }

  // fraktor-added: the oldest task of a queue.
  pure def headOf(queue: List[int]): int = if (queue.length() == 0) NO_TASK else queue[0]

  // fraktor-added: the oldest task that is not in the lane of `w`.
  pure def oldestForeign(s: State, w: int): int =
    WORKERS.exclude(Set(w)).fold(headOf(s.outside), (oldest, peer) => {
      val first = headOf(s.workers.get(peer).lane)
      if (first < oldest) first else oldest
    })

  // fraktor-added: worker `w` takes `task` and runs its callback.
  pure def taken(s: State, w: int, task: int, local: bool, passedOver: int): State = {
    ...s,
    outside: s.outside.select(t => t != task),
    workers: WORKERS.mapBy(other => {
      val it = s.workers.get(other)
      val lane = it.lane.select(t => t != task)
      if (other != w) { ...it, lane: lane }
      else {
        phase: Running, task: task, lane: lane, mayHoldTasks: true, calls: false,
        streak: nextStreak(it.streak, local), passedOver: passedOver,
      }
    }),
    seen: contract::runs(s.seen, task, passedOver),
  }

  // fraktor-added: `TaskQueues::claim` of worker `w` while tasks wait.
  pure def claimed(s: State, w: int): State = {
    val me = s.workers.get(w)
    val own = me.lane.length()
    val foreign = oldestForeign(s, w)
    val local = prefersLocal(own, if (foreign == NO_TASK) 0 else 1, me.streak)
    val task = if (not(local)) foreign else if (s.lifo) me.lane[own - 1] else me.lane[0]
    taken(s, w, task, local, if (local and foreign != NO_TASK) me.passedOver + 1 else 0)
  }

  // fraktor-added: the tasks in all queues.
  pure def waitingTasks(s: State): Set[int] =
    1.to(MAX_TASKS).filter(task => or {
      s.outside.indices().exists(i => s.outside[i] == task),
      WORKERS.exists(w => s.workers.get(w).lane.indices().exists(i => s.workers.get(w).lane[i] == task)),
    })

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
  pure def woken(s: State, w: int): State =
    opened({ ...s, signalled: if (s.signalled > 0) s.signalled - 1 else 0 }, w, Take)

  // fraktor-added: the look counts the tasks in the lane of `peer`.
  pure def laneVisited(s: State, peer: int): State = {
    val seen = s.look.seen + s.workers.get(peer).lane.length()
    { ...s, look: { ...s.look, lanes: s.look.lanes.exclude(Set(peer)), seen: seen } }
  }

  // fraktor-added: the look counts the tasks from outside, after those of the lanes.
  pure def outsideVisited(s: State): State =
    { ...s, look: { ...s.look, outside: true, seen: s.look.seen + s.outside.length() } }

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

  // fraktor-added: the end of a look for a task. What the worker leaves behind needs another one.
  pure def tookOrSlept(s: State): State = {
    val w = s.look.worker
    if (hasSurplus(s)) summoned(left(s, w), s.look.seen)
    else if (s.look.seen > 0) summoned(claimed(s, w), s.look.seen - 1)
    else if (s.look.errand == Expire or s.closed) left(s, w)
    else slept(s, w)
  }

  // fraktor-added: the end of a look for a panicked worker. A closed pool without a task keeps its thread.
  pure def replaced(s: State): State = {
    val w = s.look.worker
    if (hasSurplus(s)) summoned(left(s, w), s.look.seen)
    else moved(s, w, if (s.closed and s.look.seen == 0) Searched else Starting)
  }

  // fraktor-added: the end of a look for a callback that begins to block.
  pure def blocked(s: State): State = {
    val inside = { ...s, workers: s.workers.setBy(s.look.worker, it => { ...it, phase: Blocked }) }
    summoned(inside, s.look.seen)
  }

  // fraktor-added: the look is over. If others took every task it has seen, it begins again.
  pure def settled(s: State): State = {
    val errand = s.look.errand
    val looksAgain = (errand == Take or errand == Expire) and s.look.seen > 0
      and not(hasSurplus(s)) and waitingTasks(s) == Set()
    if (looksAgain) opened(s, s.look.worker, errand)
    else {
      val done = match errand {
        | Replace => replaced(s)
        | Block => blocked(s)
        | _ => tookOrSlept(s)
      }
      published(done)
    }
  }

  // fraktor-added: the pool closes. Every sleeping worker wakes.
  pure def closedPool(s: State): State = published({ ...s, closed: true })

  // fraktor-added: the callback of `w` leaves its blocking section.
  pure def unblocked(s: State, w: int): State =
    published({ ...s, workers: s.workers.setBy(w, it => { ...it, phase: Running }) })

  // fraktor-added: nobody holds the pool's lock.
  pure def isFree(s: State): bool = count(s, Looking) == 0

  // fraktor-added: a sleeping worker has a reason to wake.
  pure def wakes(s: State): bool = s.signalled > 0 or s.closed or hasSurplus(s)

  // fraktor-added: no thread is on its way, and no submission waits for the pool's lock.
  pure def isResting(s: State): bool = and {
    s.outsideCalls == 0,
    WORKERS.forall(w => {
      val it = s.workers.get(w)
      not(it.calls) and Set(Gone, Running, Blocked, Asleep).contains(it.phase)
    }),
    count(s, Asleep) == 0 or not(wakes(s)),
  }

  // fraktor-added: what the contract sees.
  pure def sightOf(s: State): contract::Sight =
    { resting: isResting(s), waiting: waitingTasks(s), free: asleep(s) + unspawned(s) }

  // fraktor-added: what a thread wants once it gets the pool's lock.
  pure def errandOf(phase: Phase): Errand =
    match phase {
      | Panicked => Replace
      | Entering => Block
      | _ => Take
    }

  // fraktor-added: a look from its beginning to its end, while nobody else moves.
  pure def lookedThrough(s: State): State = {
    val lanes = s.look.lanes.fold(s, (sum, peer) => laneVisited(sum, peer))
    val seen = outsideVisited(lanes)
    settled(seen)
  }

  // fraktor-added: one more section under the pool's lock, if a thread waits for it.
  pure def advanced(s: State): State = {
    val callers = WORKERS.filter(w => s.workers.get(w).calls)
    val coming = WORKERS.filter(w =>
      Set(Starting, Searched, Panicked, Entering).contains(s.workers.get(w).phase))
    val sleepers = WORKERS.filter(w => s.workers.get(w).phase == Asleep)
    if (count(s, Looking) > 0) lookedThrough(s)
    else if (s.outsideCalls > 0) called(s, Outside)
    else if (callers != Set()) called(s, Callback(lowest(callers)))
    else if (coming != Set()) {
      val w = lowest(coming)
      lookedThrough(opened(s, w, errandOf(s.workers.get(w).phase)))
    }
    else if (sleepers != Set() and wakes(s)) lookedThrough(woken(s, lowest(sleepers)))
    else if (sleepers != Set() and s.expires) lookedThrough(opened(s, lowest(sleepers), Expire))
    else s
  }

  // fraktor-added: the first worker of a set.
  pure def lowest(workers: Set[int]): int =
    if (workers.contains(1)) 1 else if (workers.contains(2)) 2 else 3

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

  // fraktor-added: a pool whose first `busy` workers run a callback each, and whose others sleep or have no
  // thread. Worker 1 has taken `streak` tasks of its own in a row. `blocks`: its callback is blocked.
  pure def poolOf(busy: int, sleeping: int, streak: int, blocks: bool, lifo: bool, expires: bool): State = {
    val workers = WORKERS.mapBy(w => {
      phase:
        if (w == 1 and blocks) Blocked
        else if (w <= busy) Running
        else if (w <= busy + sleeping) Asleep
        else Gone,
      task: if (w <= busy) w else 0,
      lane: List(), mayHoldTasks: w <= busy, calls: false,
      streak: if (w == 1) streak else 0, passedOver: if (w == 1) streak else 0,
    })
    published({
      lifo: lifo, expires: expires, workers: workers, outside: List(), outsideCalls: 0, signalled: 0,
      look: { worker: 0, errand: Take, lanes: Set(), outside: false, seen: 0 },
      gate: {
        asleep: 0, signalled: 0, starting: 0, unspawned: 0,
        looking: false, closed: false, surplus: false, full: false,
      },
      next: busy + 1, newestOutside: 0, refused: 0, closed: false, seen: contract::initial,
    })
  }

  // fraktor-added: the same without a blocked callback, for the runs below.
  pure def startOf(busy: int, sleeping: int, streak: int, lifo: bool): State =
    poolOf(busy, sleeping, streak, false, lifo, false)

  // fraktor-added: any mix of busy, blocked, sleeping, and missing workers. A short check then reaches the cap
  // and the workers that take the place of a blocked one.
  action init: bool = {
    nondet busy = 0.to(PARALLELISM).oneOf()
    nondet sleeping = 0.to(PARALLELISM).oneOf()
    nondet streak = 0.to(contract::LOCAL_CLAIM_CAP).oneOf()
    nondet blocks = Set(false, true).oneOf()
    nondet lifo = Set(false, true).oneOf()
    all {
      busy + sleeping <= (if (blocks) PARALLELISM + 1 else PARALLELISM),
      busy > 0 or (streak == 0 and not(blocks)),
      state' = poolOf(busy, sleeping, streak, blocks, lifo, false),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:50-58
  action start: bool = {
    nondet lifo = Set(false, true).oneOf()
    nondet expires = Set(false, true).oneOf()
    state' = poolOf(0, 0, 0, false, lifo, expires)
  }

  // fraktor-added: a task from outside goes to its queue.
  action submit: bool = all { state.next <= MAX_TASKS, state' = pushed(state, Outside) }

  // fraktor-added: a callback submits to its own pool.
  action fork(w: int): bool = all {
    state.next <= MAX_TASKS,
    Set(Running, Blocked).contains(state.workers.get(w).phase),
    not(state.workers.get(w).calls),
    state' = pushed(state, Callback(w)),
  }

  // fraktor-added: a submission from outside gets the pool's lock.
  action summonForOutside: bool = all {
    isFree(state),
    state.outsideCalls > 0,
    state' = called(state, Outside),
  }

  // fraktor-added: the submission of a callback gets the pool's lock.
  action summonForCallback(w: int): bool = all {
    isFree(state),
    state.workers.get(w).calls,
    state' = called(state, Callback(w)),
  }

  // fraktor-added: a callback returns, and its worker finds the next task without the pool's lock.
  action claimNext(w: int): bool = all {
    state.workers.get(w).phase == Running,
    not(state.workers.get(w).calls),
    not(state.gate.surplus),
    waitingTasks(state) != Set(),
    state' = claimed(state, w),
  }

  // fraktor-added: a callback returns, and its worker finds no task. One may arrive meanwhile.
  action searchFails(w: int): bool = all {
    state.workers.get(w).phase == Running,
    not(state.workers.get(w).calls),
    state' = moved(state, w, Searched),
  }

  // fraktor-added: a callback panics.
  action panicIn(w: int): bool = all {
    state.workers.get(w).phase == Running,
    not(state.workers.get(w).calls),
    state' = moved(state, w, Panicked),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:501-514
  action enterBlocking(w: int): bool = all {
    state.workers.get(w).phase == Running,
    not(state.workers.get(w).calls),
    state' = { ...state, workers: state.workers.setBy(w, it => { ...it, phase: Entering }) },
  }

  // fraktor-added: a callback leaves its blocking section. The pool may have a worker too many then.
  action leaveBlocking(w: int): bool = all {
    isFree(state),
    state.workers.get(w).phase == Blocked,
    not(state.workers.get(w).calls),
    state' = unblocked(state, w),
  }

  // fraktor-added: a thread that is on its way gets the pool's lock.
  action openLook(w: int): bool = all {
    isFree(state),
    Set(Starting, Searched, Panicked, Entering).contains(state.workers.get(w).phase),
    state' = opened(state, w, errandOf(state.workers.get(w).phase)),
  }

  // fraktor-added: a sleeping worker wakes for a signal, for the close, or because it is one too many.
  action wake(w: int): bool = all {
    isFree(state),
    state.workers.get(w).phase == Asleep,
    wakes(state),
    state' = woken(state, w),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinPoolConstants.scala:22
  action expire(w: int): bool = all {
    isFree(state),
    state.workers.get(w).phase == Asleep,
    not(wakes(state)),
    state' = opened(state, w, Expire),
  }

  // fraktor-added: the look takes the lock of a lane.
  action visitLane(w: int): bool = all {
    not(isFree(state)),
    state.look.lanes.contains(w),
    state' = laneVisited(state, w),
  }

  // fraktor-added: the look takes the lock of the outside queue.
  action visitOutside: bool = all {
    not(isFree(state)),
    state.look.lanes == Set(),
    not(state.look.outside),
    state' = outsideVisited(state),
  }

  // fraktor-added: the look is over, and the pool's lock is free again.
  action settleLook: bool = all {
    not(isFree(state)),
    state.look.outside,
    state' = settled(state),
  }

  // fraktor-added: the pool closes.
  action close: bool = all { isFree(state), not(state.closed), state' = closedPool(state) }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet w = WORKERS.oneOf()
    any {
      submit,
      fork(w),
      summonForOutside,
      summonForCallback(w),
      claimNext(w),
      searchFails(w),
      panicIn(w),
      enterBlocking(w),
      leaveBlocking(w),
      openLook(w),
      wake(w),
      expire(w),
      visitLane(w),
      visitOutside,
      settleLook,
      close,
    }
  }

  // fraktor-added: whether a walk of the replay goes on to submit. A closed pool refuses one task.
  pure def mayArrive(s: State): bool = and {
    s.next <= MAX_TASKS,
    waitingTasks(s).size() < MAX_WAITING,
    not(s.closed) or s.refused == 0,
  }

  // fraktor-added: a task arrives from outside while nobody holds a lock.
  action submitAtRest: bool = all { mayArrive(state), state' = rested(pushed(state, Outside)) }

  // fraktor-added: the same while a worker is free, so that no task waits afterwards.
  action submitToFree: bool = all {
    mayArrive(state),
    asleep(state) + unspawned(state) > 0,
    state' = rested(pushed(state, Outside)),
  }

  // fraktor-added: the next task of `w` would be older or younger than each one in another lane.
  pure def hasOwnAge(s: State, w: int): bool = WORKERS.exclude(Set(w)).forall(peer => {
    val lane = s.workers.get(peer).lane
    lane.indices().forall(i => lane[i] < s.newestOutside)
  })

  // fraktor-added: the callback of `task` submits while nobody holds a lock.
  action forkAtRest(task: int): bool = all {
    task > 0,
    mayArrive(state),
    hasOwnAge(state, workerOf(state, task)),
    state' = rested(pushed(state, Callback(workerOf(state, task)))),
  }

  // fraktor-added: the callback of `task` returns, and its worker claims a task or looks for one.
  action finish(task: int): bool = {
    val w = workerOf(state, task)
    val claims = waitingTasks(state) != Set() and not(state.gate.surplus)
    all {
      isRunning(state, task),
      state' = if (claims) claimed(state, w) else rested(moved(state, w, Searched)),
    }
  }

  // fraktor-added: the callback of `task` panics, and a new thread takes its place if one is needed.
  action panicAtRest(task: int): bool = all {
    isRunning(state, task),
    state' = rested(moved(state, workerOf(state, task), Panicked)),
  }

  // fraktor-added: the callback of `task` begins to block, and the pool makes up for it.
  action blockAtRest(task: int): bool = {
    val w = workerOf(state, task)
    all {
      isRunning(state, task),
      state' = rested({ ...state, workers: state.workers.setBy(w, it => { ...it, phase: Entering }) }),
    }
  }

  // fraktor-added: the same while no other callback blocks, so that two workers stay for the rest.
  action blockFirst(task: int): bool = all { count(state, Blocked) == 0, blockAtRest(task) }

  // fraktor-added: the callback of `task` stops blocking, and a sleeping worker too many ends.
  action unblockAtRest(task: int): bool = {
    val w = workerOf(state, task)
    all { task > 0, state.workers.get(w).phase == Blocked, state' = rested(unblocked(state, w)) }
  }

  // fraktor-added: the pool closes while nobody holds a lock.
  action closeAtRest: bool = all {
    not(state.closed),
    state.next > TASKS_BEFORE_CLOSE,
    state' = rested(closedPool(state)),
  }

  // fraktor-added: whether it shows who gets to the pool's lock first, a worker or a submission from outside.
  // It does when the submission would start a thread that the worker makes needless.
  pure def orderShows(s: State): bool = s.gate.asleep == 0 and s.gate.unspawned > 0

  // fraktor-added: a task arrives after the worker of `task` has searched all queues and before its look.
  action submitBehindSearch(task: int): bool = all {
    isRunning(state, task),
    state.next <= MAX_TASKS,
    waitingTasks(state) == Set(),
    not(state.closed),
    not(state.gate.surplus),
    not(orderShows(state)),
    state' = rested(pushed(moved(state, workerOf(state, task), Searched), Outside)),
  }

  // fraktor-added: a task arrives after the callback of `task` has panicked and before the look for its worker.
  action submitBehindPanic(task: int): bool = all {
    isRunning(state, task),
    state.next <= MAX_TASKS,
    not(state.closed),
    not(orderShows(state)),
    state' = rested(pushed(moved(state, workerOf(state, task), Panicked), Outside)),
  }

  // fraktor-added: the callback of `peer` submits after the look of another worker has passed its lane.
  action forkBehindLook(task: int, peer: int): bool = {
    val w = workerOf(state, task)
    val looks = opened(moved(state, w, Searched), w, Take)
    val passed = looks.look.lanes.fold(looks, (sum, lane) => laneVisited(sum, lane))
    all {
      peer > 0,
      peer != task,
      isRunning(state, task),
      state.next <= MAX_TASKS,
      waitingTasks(state) == Set(),
      not(state.closed),
      not(state.gate.surplus),
      state' = rested(pushed(passed, Callback(workerOf(state, peer)))),
    }
  }

  // fraktor-added: two queues get a task each before the first summon. A signal stands for one of them only.
  action submitTwice(task: int): bool = all {
    task > 0,
    state.next < MAX_TASKS,
    waitingTasks(state).size() < MAX_WAITING,
    not(state.closed),
    state' = rested(pushed(pushed(state, Outside), Callback(workerOf(state, task)))),
  }

  // fraktor-added: the pool closes between a submission and its summon.
  action closeBehindSubmit: bool = all {
    not(state.closed),
    state.next > TASKS_BEFORE_CLOSE,
    state.next <= MAX_TASKS,
    state' = rested(closedPool(pushed(state, Outside))),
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
      submitTwice(task),
      closeAtRest,
      closeBehindSubmit,
    }
  }

  // fraktor-added: the replay with little else than tasks that arrive between two steps of another thread.
  action replayRaceStep: bool = {
    nondet task = callbacks(state).oneOf()
    nondet peer = callbacks(state).oneOf()
    any {
      submitToFree,
      submitBehindSearch(task),
      submitBehindPanic(task),
      forkBehindLook(task, peer),
    }
  }

  // fraktor-added: negative control. The worker of `task` sleeps right after its search has failed, without a
  // look. The task that has arrived in between waits, and its submitter saw nobody to call.
  action mutantSleepWithoutLook(task: int): bool = {
    val w = workerOf(state, task)
    val arrived = pushed(moved(state, w, Searched), Outside)
    all {
      isRunning(state, task),
      state.next <= MAX_TASKS,
      waitingTasks(state) == Set(),
      not(state.closed),
      not(state.expires),
      not(state.gate.surplus),
      arrived.outsideCalls == 0,
      state' = published(slept(arrived, w)),
    }
  }

  // fraktor-added: negative control. The callback of `peer` reads the gate before it has the lock of its lane.
  // Then a worker looks and sleeps. The callback still believes that everybody is busy, and calls nobody.
  action mutantReadGateBeforePush(task: int, peer: int): bool = {
    val asleep = rested(moved(state, workerOf(state, task), Searched))
    all {
      peer > 0,
      peer != task,
      isRunning(state, task),
      state.next <= MAX_TASKS,
      waitingTasks(state) == Set(),
      not(state.closed),
      not(state.expires),
      not(state.gate.surplus),
      not(callsForWorker(state.gate, 1)),
      state' = queued(asleep, Callback(workerOf(state, peer)), false),
    }
  }

  // fraktor-added: negative control. Two queues get a task each, and one signal is sent. The worker that
  // answers takes the older task and tells nobody about the other one.
  action mutantDropHandOn(task: int): bool = {
    val both = pushed(pushed(state, Outside), Callback(workerOf(state, task)))
    val sleepers = WORKERS.filter(w => state.workers.get(w).phase == Asleep)
    all {
      task > 0,
      state.next < MAX_TASKS,
      not(state.closed),
      sleepers != Set(),
      state.gate.asleep + state.gate.unspawned == 2,
      state' = {
        val quiet = claimed(called(called(both, Outside), Callback(workerOf(state, task))), lowest(sleepers))
        published({ ...quiet, signalled: 0 })
      },
    }
  }

  // fraktor-added: negative control. The worker of `task` stays with its own lane past the cap.
  action mutantIgnoreCap(task: int): bool = {
    val w = workerOf(state, task)
    val me = state.workers.get(w)
    all {
      isRunning(state, task),
      not(state.gate.surplus),
      me.streak == contract::LOCAL_CLAIM_CAP,
      me.lane.length() > 0,
      oldestForeign(state, w) != NO_TASK,
      state' = taken(state, w, if (state.lifo) me.lane[me.lane.length() - 1] else me.lane[0], true, me.passedOver + 1),
    }
  }

  // fraktor-added: negative control. A task goes to its queue though the pool is closed.
  action mutantAcceptAfterClose: bool = all {
    state.closed,
    state.next <= MAX_TASKS,
    state' = queued(state, Outside, false),
  }

  // fraktor-added: negative control. The worker of `task` runs the oldest task from outside and leaves it queued.
  action mutantRunTwice(task: int): bool = all {
    isRunning(state, task),
    state.outside.length() > 0,
    state' = { ...claimed(state, workerOf(state, task)), outside: state.outside },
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

  // fraktor-added: every promise of the contract is kept.
  val promisesKept: bool = contract::contractHolds(state.seen, sightOf(state))

  // fraktor-added: each signal has a worker to answer it.
  val signalsHaveSleepers: bool = state.signalled <= count(state, Asleep)

  // fraktor-added: a look leaves out no lane with a task.
  val hiddenLanesAreEmpty: bool = WORKERS.forall(w =>
    not(state.workers.get(w).mayHoldTasks) implies state.workers.get(w).lane == List())

  // fraktor-added: whoever holds no lock sees the state that the last section left behind.
  val gateIsCurrent: bool = isFree(state) implies state.gate == viewOf(state)

  // fraktor-added: a pool that says it is full has as many workers that are neither free nor blocked. One that
  // looks counts here, because it may have come from a callback.
  val fullIsTrue: bool = state.gate.full implies
    WORKERS.filter(w => not(Set(Gone, Starting, Blocked).contains(state.workers.get(w).phase))).size()
      >= PARALLELISM

  // fraktor-added: the contract and the rules above.
  val invariant: bool = and {
    contract::contractHolds(state.seen, sightOf(state)),
    signalsHaveSleepers,
    hiddenLanesAreEmpty,
    gateIsCurrent,
    fullIsTrue,
  }

  // fraktor-added: the invariant, and every step of a replay ends with all threads at rest.
  val replayInvariant: bool = invariant and isResting(state)

  // fraktor-added: the task arrives after the search. Its submitter calls nobody, and the look finds it.
  run taskBehindASearchIsFoundTest = (state' = startOf(2, 0, 0, false))
    .then(searchFails(1)).then(submit)
    .expect(state.outsideCalls == 0 and state.outside == [3] and invariant)
    .then(openLook(1)).then(visitLane(1)).then(visitLane(2)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 3 and isResting(state) and invariant)

  // fraktor-added: the task arrives after the look has passed its queue. Its submitter reads the note.
  run taskBehindALookCallsTheSleeperTest = (state' = startOf(2, 0, 0, false))
    .then(searchFails(1)).then(openLook(1)).then(visitLane(1)).then(visitLane(2)).then(fork(2))
    .expect(state.workers.get(2).calls and state.look.seen == 0 and invariant)
    .then(visitOutside).then(settleLook)
    .expect(state.gate.asleep == 1 and not(isResting(state)) and invariant)
    .then(summonForCallback(2)).then(wake(1)).then(visitLane(2)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 3 and state.workers.get(2).lane == List() and invariant)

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
    .then(finish(1)).expect(count(state, Gone) == 3 and isResting(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala:64-80
  run busyWorkerYieldsToTheOutsideTest = (state' = startOf(2, 0, 0, false))
    .then(submit).then(fork(1)).then(claimNext(1)).then(fork(1)).then(claimNext(1)).then(fork(1)).then(claimNext(1))
    .expect(state.workers.get(1).task == 6 and state.workers.get(1).passedOver == 3 and invariant)
    .then(fork(1)).then(claimNext(1))
    .expect(state.workers.get(1).task == 3 and state.workers.get(1).lane == [7] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:488-490
  run lifoTakesTheNewestOfItsOwnTest = (state' = startOf(2, 0, 0, true))
    .then(fork(1)).then(fork(1)).then(claimNext(1)).expect(state.workers.get(1).task == 4 and invariant)
    .then(claimNext(2)).expect(state.workers.get(2).task == 3 and invariant)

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
    .expect(state.workers.get(3).phase == Gone and state.outside == [4] and invariant)

  // fraktor-added: the worker that got the signal turns out to be one too many. It hands the signal on.
  run surplusWorkerHandsOnTest = (state' = poolOf(1, 2, 0, true, false, false))
    .then(submit).then(summonForOutside).then(leaveBlocking(1))
    .expect(state.signalled == 1 and state.gate.surplus and invariant)
    .then(wake(2)).then(visitLane(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(2).phase == Gone and state.signalled == 1 and invariant)
    .then(wake(3)).then(visitLane(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(3).task == 2 and isResting(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinPoolConstants.scala:22
  run idleWorkerEndsTest = (state' = startOf(0, 1, 0, false))
    .then(expire(1)).then(visitOutside).then(submit)
    .expect(state.outsideCalls == 1 and invariant)
    .then(settleLook).expect(state.workers.get(1).phase == Gone and invariant)
    .then(summonForOutside).then(openLook(1)).then(visitOutside).then(settleLook)
    .expect(state.workers.get(1).task == 1 and isResting(state) and invariant)

  // fraktor-added: a worker that wakes only to find nothing does not fill the pool.
  run lookDoesNotFillThePoolTest = (state' = startOf(1, 1, 0, false))
    .then(close).then(wake(2)).expect(not(state.gate.full) and state.gate.looking and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantSleepWithoutLookTest = (state' = startOf(2, 0, 0, false))
    .then(mutantSleepWithoutLook(1))
    .expect(isResting(state) and state.outside == [3] and state.gate.asleep == 1 and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantReadGateBeforePushTest = (state' = startOf(2, 0, 0, false))
    .then(mutantReadGateBeforePush(1, 2))
    .expect(isResting(state) and state.workers.get(2).lane == [3] and state.gate.asleep == 1 and not(promisesKept))

  // fraktor-added: the negative control breaks the contract.
  run mutantDropHandOnTest = (state' = startOf(0, 2, 0, false))
    .then(submitAtRest).then(blockAtRest(1)).then(submitAtRest).then(finish(2)).then(mutantDropHandOn(1))
    .expect(isResting(state) and state.workers.get(1).lane == [4] and state.gate.unspawned == 1 and not(promisesKept))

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
