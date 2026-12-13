// The execution permit of a system (#688, #689;
// crates/fraktor-actor-kernel/src/kernel/executor/gated_executor.rs and
// crates/fraktor-actor/src/adaptor/held_permits.rs).
//
// A thread here is an execution context. A `std` build tells threads apart
// by the thread local of `held_permits.rs`. A `no_std` build tells contexts
// apart by the one the boundary names (`ShardBoundary::reentry_context_id`):
// the gate records that context as the holder while it holds the permit,
// and a call reuses the permit only when its context is the holder. Both
// keep `takenAt` below. The reentry and dead-letter runs are replayed against
// both builds by tools/no-std-reentry-verify/tests/execution_permit_mbt.rs.
// The kernel MBT in execution_permit_mbt_test.rs replays random traces of
// `step` and a fixed publication trace on the threaded test host.
//
// Each system has one permit. A thread that calls into a system either
// takes the permit, reuses the permit it already holds further out on its
// own call stack, or is refused at once when another thread holds it
// (`already borrowed: re-entrant or concurrent use`, until stage 5, #256).
// A call that returns or unwinds gives back only what it took: a reuse
// gives back nothing, and the call that took the permit releases it.
//
// A thread's call stack is `depthOf(t)` frames deep. Frame `i` of thread `t`
// calls into system `fSys(t, i)`, and `fTake(t, i)` says whether that call
// took the permit or reuses one taken further out. `takenAtOf(t, s)` is the
// record of the permits each thread holds, the thread local of
// `held_permits.rs`, which the implementation reads to choose between taking
// and reusing: the frame that took the permit of a system, or `NOT_HELD`.
// The invariants tie it to the owner of each permit and to the frames on the
// stack. Two threads and two systems are the least that show a refusal and a
// call through another system, and three frames the least that show both
// inside one stack.
//
// State variables are stored as flat scalars (`d1`/`d2`, `o1`/`o2`,
// `ta11`..`ta22`, `s10`..`s22`, `k10`..`k22`, `p1`/`p2`, `w1`/`w2`,
// `wt1`/`wt2`, `sl1`/`sl2`, `ct1`/`ct2`) instead of tuple-keyed maps so
// Apalache verifies 4 steps within the PR time budget (#1950).
module execution_permit {
  // Threads and systems are 1 and 2; 0 is "none" for the owner.
  pure val threads = Set(1, 2)
  pure val systems = Set(1, 2)
  pure val slots = Set(0, 1, 2)
  pure val maxDepth = 3

  // The outcome of the last step, for the runs below.
  pure val TAKEN = 1
  pure val REUSED = 2
  pure val REFUSED = 3
  pure val RETURNED = 4
  // The outcomes of `readDeadLetters` below, which leaves the stacks and
  // the permits as they are. Only the broken version reaches READ_REFUSED.
  pure val READ = 5
  pure val READ_REFUSED = 6
  // A call into a system that runs on a pool (#256): it waits for the
  // permit instead of being refused, and the holder hands the permit to the
  // waiter that came first when it gives the permit back.
  pure val WAITING = 7
  pure val HANDED = 8
  // A caller that waits for work without holding the permit
  // (`await_envelope`, #256), and its waking.
  pure val SLEPT = 9
  // A run of a calling-thread mailbox that finds the permit held by another
  // thread: it takes nothing and leaves the run to that thread (#259, #1831).
  pure val DEFERRED = 10
  // The broken version of a call that is refused while a calling-thread run
  // of another thread holds the permit, instead of waiting for it.
  pure val CT_REFUSED = 11

  pure val NOT_HELD = maxDepth

  // Call stack depths for threads 1 and 2.
  var d1: int
  var d2: int
  // Stack frame system IDs (`s<t><i>`) and take flags (`k<t><i>`).
  var s10: int
  var s11: int
  var s12: int
  var s20: int
  var s21: int
  var s22: int
  var k10: bool
  var k11: bool
  var k12: bool
  var k20: bool
  var k21: bool
  var k22: bool
  // Frame index at which thread `t` took system `s`'s permit, or `NOT_HELD`.
  var ta11: int
  var ta12: int
  var ta21: int
  var ta22: int
  // Current permit owner for systems 1 and 2, or 0.
  var o1: int
  var o2: int
  var last: int
  // The thread and the system of the last step, for the replay of
  // tools/no-std-reentry-verify: 0 when the step names none. An unwind
  // returns like a leave and names no system.
  var lastThread: int
  var lastSystem: int
  // Whether each system runs on a pool (#256, stage 5a of #234). A call into
  // a non-pooled system is refused at once unless held by a calling-thread run.
  var p1: bool
  var p2: bool
  // The system each thread waits for, or 0. A waiting thread does nothing
  // until the permit is handed to it.
  var w1: int
  var w2: int
  // The thread that waits for each system's permit, or 0. With two threads
  // at most one waits for a system: its holder cannot wait for it, so the
  // first come is the only one, and a slot stands for the queue.
  var wt1: int
  var wt2: int
  // The system each thread sleeps in while it waits for work, or 0
  // (`await_envelope`). A sleeping thread does nothing until it wakes.
  var sl1: int
  var sl2: int
  // Whether a calling-thread run took each system's permit on its sender's
  // thread (#259). While one holds the permit of a system without a pool, a
  // caller from another thread waits for it as for a system on a pool, as
  // Pekko's `CallingThreadDispatcher` waits for the actor's lock
  // (`CallingThreadDispatcher.scala:310-336`); the holder's permit counts as
  // one others wait for (W1).
  var ct1: bool
  var ct2: bool

  def depthOf(t: int): int = if (t == 1) d1 else d2

  def fSys(t: int, i: int): int =
    if (t == 1) (if (i == 0) s10 else if (i == 1) s11 else s12)
    else (if (i == 0) s20 else if (i == 1) s21 else s22)

  def fTake(t: int, i: int): bool =
    if (t == 1) (if (i == 0) k10 else if (i == 1) k11 else k12)
    else (if (i == 0) k20 else if (i == 1) k21 else k22)

  def takenAtOf(t: int, s: int): int =
    if (t == 1) (if (s == 1) ta11 else ta12) else (if (s == 1) ta21 else ta22)

  def ownerOf(s: int): int = if (s == 1) o1 else o2
  def isPooled(s: int): bool = if (s == 1) p1 else p2
  def waitOf(t: int): int = if (t == 1) w1 else w2
  def waiterOf(s: int): int = if (s == 1) wt1 else wt2
  def sleepOf(t: int): int = if (t == 1) sl1 else sl2
  def isCt(s: int): bool = if (s == 1) ct1 else ct2

  def held(t: int, s: int): bool = takenAtOf(t, s) != NOT_HELD

  // W1 looks at the permits of systems with waiters only: a system without
  // them makes no one wait, so its permit closes no circle of waits.
  def holdsAWaitedPermit(t: int): bool =
    ((p1 or ct1) and held(t, 1)) or ((p2 or ct2) and held(t, 2))

  // Whether a caller of `s` that holds no waited permit waits for it.
  def waitedFor(s: int): bool = isPooled(s) or isCt(s)

  def idle(t: int): bool = waitOf(t) == 0 and sleepOf(t) == 0

  action initWith(pool: Set[int]): bool = all {
    p1' = pool.contains(1),
    p2' = pool.contains(2),
    w1' = 0, w2' = 0,
    wt1' = 0, wt2' = 0,
    sl1' = 0, sl2' = 0,
    ct1' = false, ct2' = false,
    d1' = 0, d2' = 0,
    s10' = 1, s11' = 1, s12' = 1,
    s20' = 1, s21' = 1, s22' = 1,
    k10' = false, k11' = false, k12' = false,
    k20' = false, k21' = false, k22' = false,
    ta11' = NOT_HELD, ta12' = NOT_HELD,
    ta21' = NOT_HELD, ta22' = NOT_HELD,
    o1' = 0, o2' = 0,
    last' = 0,
    lastThread' = 0,
    lastSystem' = 0,
  }

  // A system that refuses another thread at once: one without a pool, as
  // every system was before #256, and every system of a no_std build.
  action initRefusing = initWith(Set())

  action init = initAny

  action keepFrames = all {
    d1' = d1, d2' = d2,
    s10' = s10, s11' = s11, s12' = s12,
    s20' = s20, s21' = s21, s22' = s22,
    k10' = k10, k11' = k11, k12' = k12,
    k20' = k20, k21' = k21, k22' = k22,
  }

  action keepTaken = all { ta11' = ta11, ta12' = ta12, ta21' = ta21, ta22' = ta22 }
  action keepOwners = all { o1' = o1, o2' = o2 }
  action keepWait = all { w1' = w1, w2' = w2, wt1' = wt1, wt2' = wt2 }
  action keepCt = all { ct1' = ct1, ct2' = ct2 }
  action keepSleep = all { sl1' = sl1, sl2' = sl2 }
  action keepPool = all { p1' = p1, p2' = p2 }

  action keepWaits = all { keepPool, keepWait, keepSleep, keepCt }

  // Any systems may run on a pool, for the random runs.
  action initAny = {
    nondet pool = systems.powerset().oneOf()
    initWith(pool)
  }

  action push(t: int, s: int, take: bool): bool = all {
    d1' = if (t == 1) d1 + 1 else d1,
    d2' = if (t == 2) d2 + 1 else d2,
    s10' = if (t == 1 and d1 == 0) s else s10,
    s11' = if (t == 1 and d1 == 1) s else s11,
    s12' = if (t == 1 and d1 == 2) s else s12,
    s20' = if (t == 2 and d2 == 0) s else s20,
    s21' = if (t == 2 and d2 == 1) s else s21,
    s22' = if (t == 2 and d2 == 2) s else s22,
    k10' = if (t == 1 and d1 == 0) take else k10,
    k11' = if (t == 1 and d1 == 1) take else k11,
    k12' = if (t == 1 and d1 == 2) take else k12,
    k20' = if (t == 2 and d2 == 0) take else k20,
    k21' = if (t == 2 and d2 == 1) take else k21,
    k22' = if (t == 2 and d2 == 2) take else k22,
  }

  action takePermit(t: int, s: int): bool = all {
    push(t, s, true),
    ta11' = if (t == 1 and s == 1) d1 else ta11,
    ta12' = if (t == 1 and s == 2) d1 else ta12,
    ta21' = if (t == 2 and s == 1) d2 else ta21,
    ta22' = if (t == 2 and s == 2) d2 else ta22,
    o1' = if (s == 1) t else o1,
    o2' = if (s == 2) t else o2,
  }

  // A call into `s` from thread `t` (`Executor::lend`). With `mayWaitHolding`,
  // the broken version, a thread waits even while it holds another permit.
  // With `ignoresCallingThread`, the broken version, a caller is refused
  // while a calling-thread run holds the permit of a system without a pool.
  action callWith(t: int, s: int, mayWaitHolding: bool, ignoresCallingThread: bool): bool = all {
    idle(t),
    depthOf(t) < maxDepth,
    lastThread' = t,
    lastSystem' = s,
    keepPool,
    keepSleep,
    keepCt,
    if (held(t, s)) all {
      push(t, s, false),
      keepTaken,
      keepOwners,
      last' = REUSED,
      keepWait,
    } else if (ownerOf(s) == 0) all {
      takePermit(t, s),
      last' = TAKEN,
      keepWait,
    } else if (ignoresCallingThread and not(isPooled(s)) and isCt(s) and not(holdsAWaitedPermit(t))) all {
      keepFrames,
      keepTaken,
      keepOwners,
      last' = CT_REFUSED,
      keepWait,
    } else if (waitedFor(s) and (mayWaitHolding or not(holdsAWaitedPermit(t)))) all {
      // W1: only a thread that holds no permit waits.
      keepFrames,
      keepTaken,
      keepOwners,
      last' = WAITING,
      w1' = if (t == 1) s else w1,
      w2' = if (t == 2) s else w2,
      wt1' = if (s == 1) t else wt1,
      wt2' = if (s == 2) t else wt2,
    } else all {
      keepFrames,
      keepTaken,
      keepOwners,
      last' = REFUSED,
      keepWait,
    },
  }

  action callStep(t: int, s: int): bool = all {
    idle(t),
    depthOf(t) < maxDepth,
    lastThread' = t,
    lastSystem' = s,
    keepPool,
    keepSleep,
    keepCt,
    if (held(t, s)) all {
      push(t, s, false),
      keepTaken,
      keepOwners,
      last' = REUSED,
      keepWait,
    } else if (ownerOf(s) == 0) all {
      takePermit(t, s),
      last' = TAKEN,
      keepWait,
    } else if (waitedFor(s) and not(holdsAWaitedPermit(t))) all {
      // W1: only a thread that holds no permit waits.
      keepFrames,
      keepTaken,
      keepOwners,
      last' = WAITING,
      w1' = if (t == 1) s else w1,
      w2' = if (t == 2) s else w2,
      wt1' = if (s == 1) t else wt1,
      wt2' = if (s == 2) t else wt2,
    } else all {
      keepFrames,
      keepTaken,
      keepOwners,
      last' = REFUSED,
      keepWait,
    },
  }

  action call(t: int, s: int): bool = callStep(t, s)

  action bugCallWaitingWhileHolding(t: int, s: int): bool = callWith(t, s, true, false)

  action bugCallIgnoringCallingThreadRun(t: int, s: int): bool = callWith(t, s, false, true)

  // A run of a calling-thread mailbox on thread `t`, the sender's thread, for
  // an actor of `s` (`Executor::try_lend_calling_thread`). It reuses a permit
  // `t` holds, takes a free one and marks it as its own, and otherwise takes
  // nothing: the thread that holds the permit runs it later (#1831).
  action callCallingThread(t: int, s: int): bool = all {
    idle(t),
    depthOf(t) < maxDepth,
    lastThread' = t,
    lastSystem' = s,
    keepPool,
    keepSleep,
    keepWait,
    if (held(t, s)) all {
      push(t, s, false),
      keepTaken,
      keepOwners,
      keepCt,
      last' = REUSED,
    } else if (ownerOf(s) == 0) all {
      takePermit(t, s),
      ct1' = if (s == 1) true else ct1,
      ct2' = if (s == 2) true else ct2,
      last' = TAKEN,
    } else all {
      keepFrames,
      keepTaken,
      keepOwners,
      keepCt,
      last' = DEFERRED,
    },
  }

  // A thread waits for work in the system of its innermost call
  // (`await_envelope`) when that call took the permit of a system with
  // waiters and it holds no other such permit (`sleep_released`): it gives
  // the permit back as a leave does, so that a waiter takes it, and sleeps.
  // `wake` takes it back. The permits of outer calls into systems without
  // waiters stay held: no one waits for them.
  def canSleep(t: int): bool = idle(t) and depthOf(t) > 0 and {
    val top = depthOf(t) - 1
    val s = fSys(t, top)
    val other = 3 - s
    fTake(t, top) and isPooled(s)
      and not((isPooled(other) or isCt(other)) and held(t, other))
  }

  action sleep(t: int): bool = all { canSleep(t), giveBack(t, false, true) }

  // The broken version of `canSleep` from before #259 counts only the
  // permits of systems on a pool as waited for, so a thread whose
  // calling-thread run holds a permit gives back another and sleeps, while a
  // caller waits for the first (`quint verify`'s counterexample, fixed to
  // match `GatedExecutor::sleep_released`).
  def canSleepIgnoringCallingThread(t: int): bool = idle(t) and depthOf(t) > 0 and {
    val top = depthOf(t) - 1
    val s = fSys(t, top)
    val other = 3 - s
    fTake(t, top) and isPooled(s)
      and not(isPooled(other) and held(t, other))
  }

  action bugSleepIgnoringCallingThread(t: int): bool = all {
    canSleepIgnoringCallingThread(t), giveBack(t, false, true),
  }

  // The broken version sleeps holding the permit.
  action bugSleepHolding(t: int): bool = all {
    canSleep(t),
    val s = fSys(t, depthOf(t) - 1)
    all {
      keepFrames,
      keepTaken,
      keepOwners,
      keepWait,
      keepPool,
      keepCt,
      sl1' = if (t == 1) s else sl1,
      sl2' = if (t == 2) s else sl2,
      last' = SLEPT,
      lastThread' = t,
      lastSystem' = s,
    },
  }

  // A sleeping thread wakes and takes the permit back, or waits for it
  // behind the callers that came first. A thread that slept holding it
  // (the broken version) still holds it.
  action wake(t: int): bool = all {
    waitOf(t) == 0,
    sleepOf(t) != 0,
    keepCt,
    keepPool,
    val s = sleepOf(t)
    all {
      sl1' = if (t == 1) 0 else sl1,
      sl2' = if (t == 2) 0 else sl2,
      lastThread' = t,
      lastSystem' = s,
      if (held(t, s)) all {
        keepFrames,
        keepTaken,
        keepOwners,
        keepWait,
        last' = REUSED,
      } else if (ownerOf(s) == 0) all {
        takePermit(t, s),
        last' = TAKEN,
        keepWait,
      } else all {
        keepFrames,
        keepTaken,
        keepOwners,
        last' = WAITING,
        w1' = if (t == 1) s else w1,
        w2' = if (t == 2) s else w2,
        wt1' = if (s == 1) t else wt1,
        wt2' = if (s == 2) t else wt2,
      },
    },
  }

  // The innermost call of `t` returns or unwinds. A permit it gives back
  // goes to the first thread that waits for it, whose call then takes it;
  // with `barges`, the broken version, it is left free for anyone.
  action giveBack(t: int, barges: bool, sleeps: bool): bool = all {
    idle(t),
    depthOf(t) > 0,
    keepPool,
    val top = depthOf(t) - 1
    val took = fTake(t, top)
    val s = fSys(t, top)
    val w = if (took and not(barges)) waiterOf(s) else 0
    all {
      ta11' = if (t == 1 and s == 1 and took) NOT_HELD else if (w == 1 and s == 1) d1 else ta11,
      ta12' = if (t == 1 and s == 2 and took) NOT_HELD else if (w == 1 and s == 2) d1 else ta12,
      ta21' = if (t == 2 and s == 1 and took) NOT_HELD else if (w == 2 and s == 1) d2 else ta21,
      ta22' = if (t == 2 and s == 2 and took) NOT_HELD else if (w == 2 and s == 2) d2 else ta22,
      o1' = if (took and s == 1) w else o1,
      o2' = if (took and s == 2) w else o2,
      // The run that took the permit gives it back; a waiter it is handed
      // to holds it as an ordinary call.
      ct1' = if (took and s == 1) false else ct1,
      ct2' = if (took and s == 2) false else ct2,
      d1' = if (t == 1) top else if (w == 1) d1 + 1 else d1,
      d2' = if (t == 2) top else if (w == 2) d2 + 1 else d2,
      s10' = if (w == 1 and d1 == 0) s else s10,
      s11' = if (w == 1 and d1 == 1) s else s11,
      s12' = if (w == 1 and d1 == 2) s else s12,
      s20' = if (w == 2 and d2 == 0) s else s20,
      s21' = if (w == 2 and d2 == 1) s else s21,
      s22' = if (w == 2 and d2 == 2) s else s22,
      k10' = if (w == 1 and d1 == 0) true else k10,
      k11' = if (w == 1 and d1 == 1) true else k11,
      k12' = if (w == 1 and d1 == 2) true else k12,
      k20' = if (w == 2 and d2 == 0) true else k20,
      k21' = if (w == 2 and d2 == 1) true else k21,
      k22' = if (w == 2 and d2 == 2) true else k22,
      w1' = if (w == 1) 0 else w1,
      w2' = if (w == 2) 0 else w2,
      wt1' = if (w != 0 and s == 1) 0 else wt1,
      wt2' = if (w != 0 and s == 2) 0 else wt2,
      sl1' = if (sleeps and t == 1) s else sl1,
      sl2' = if (sleeps and t == 2) s else sl2,
      last' = if (sleeps) SLEPT else if (w != 0) HANDED else RETURNED,
      lastThread' = t,
      lastSystem' = s,
    },
  }

  action leaveWith(t: int, barges: bool): bool = giveBack(t, barges, false)

  action leave(t: int): bool = leaveWith(t, false)

  action bugLeaveBarging(t: int): bool = leaveWith(t, true)

  // A panic unwinds every call of `t`, and each permit it gives back goes
  // to the first thread that waits for it, as a leave does.
  action unwindAll(t: int): bool = all {
    idle(t),
    depthOf(t) > 0,
    keepPool,
    keepSleep,
    val u = 3 - t
    val ws = waitOf(u)
    val hands = ws != 0 and held(t, ws)
    all {
      d1' = if (t == 1) 0 else if (hands) d1 + 1 else d1,
      d2' = if (t == 2) 0 else if (hands) d2 + 1 else d2,
      s10' = if (hands and u == 1 and d1 == 0) ws else s10,
      s11' = if (hands and u == 1 and d1 == 1) ws else s11,
      s12' = if (hands and u == 1 and d1 == 2) ws else s12,
      s20' = if (hands and u == 2 and d2 == 0) ws else s20,
      s21' = if (hands and u == 2 and d2 == 1) ws else s21,
      s22' = if (hands and u == 2 and d2 == 2) ws else s22,
      k10' = if (hands and u == 1 and d1 == 0) true else k10,
      k11' = if (hands and u == 1 and d1 == 1) true else k11,
      k12' = if (hands and u == 1 and d1 == 2) true else k12,
      k20' = if (hands and u == 2 and d2 == 0) true else k20,
      k21' = if (hands and u == 2 and d2 == 1) true else k21,
      k22' = if (hands and u == 2 and d2 == 2) true else k22,
      ta11' = if (t == 1) NOT_HELD else if (hands and ws == 1) d1 else ta11,
      ta12' = if (t == 1) NOT_HELD else if (hands and ws == 2) d1 else ta12,
      ta21' = if (t == 2) NOT_HELD else if (hands and ws == 1) d2 else ta21,
      ta22' = if (t == 2) NOT_HELD else if (hands and ws == 2) d2 else ta22,
      o1' = if (held(t, 1)) wt1 else o1,
      o2' = if (held(t, 2)) wt2 else o2,
      ct1' = if (held(t, 1)) false else ct1,
      ct2' = if (held(t, 2)) false else ct2,
      w1' = if (hands and u == 1) 0 else w1,
      w2' = if (hands and u == 2) 0 else w2,
      wt1' = if (hands and ws == 1) 0 else wt1,
      wt2' = if (hands and ws == 2) 0 else wt2,
      last' = if (hands) HANDED else RETURNED,
      lastThread' = t,
      lastSystem' = 0,
    },
  }

  // A read of the system's dead letters from `t`, through the handle an
  // actor took with `context.system()` before it stopped (#430, Pekko's
  // `ActorLifeCycleSpec` "have a non null context after termination"). The
  // handle the executor owns is read without the permit, so a read from a
  // thread while another one drives the system answers at once. With
  // `borrows`, the read goes through the permit, as before #430: it reuses a
  // permit its thread holds and is refused while another thread holds it.
  action readDeadLettersWith(t: int, s: int, borrows: bool): bool = all {
    keepWaits,
    keepFrames,
    keepTaken,
    keepOwners,
    last' = if (borrows and ownerOf(s) != 0 and ownerOf(s) != t) READ_REFUSED else READ,
    lastThread' = t,
    lastSystem' = s,
  }

  action readDeadLetters(t: int, s: int): bool = readDeadLettersWith(t, s, false)

  action bugReadDeadLettersBorrowing(t: int, s: int): bool = readDeadLettersWith(t, s, true)

  // The second loan of a publication (Executor::try_lend, #688 C8).
  // While the permit is held, its holder can finish publication inline.
  // Another context gets no loan, so publication is deferred.
  action publicationSecondLend(t: int, s: int, reuse: bool): bool = all {
    ownerOf(s) != 0,
    keepWaits,
    keepFrames,
    keepTaken,
    keepOwners,
    last' = if (reuse and held(t, s)) REUSED else REFUSED,
    lastThread' = t,
    lastSystem' = s,
  }

  // Thread 1 enters system 1 and leaves after `caller` tries the second loan.
  // The singleton picks carry both IDs into the replay.
  action stepPublicationWith(caller: int, reuse: bool): bool = {
    nondet t = Set(if (last == TAKEN) caller else 1).oneOf()
    nondet s = Set(1).oneOf()
    any {
      all { last == 0, call(t, s) },
      all { last == TAKEN, publicationSecondLend(t, s, reuse) },
      all { last == REUSED or last == REFUSED, leave(t) },
    }
  }

  action stepPublication = stepPublicationWith(1, true)

  action stepPublicationFromAnotherContext = stepPublicationWith(2, true)

  action stepPublicationWithoutReuse = stepPublicationWith(1, false)

  // A system with a pool, for the fixed replay of a calling-thread run that
  // sleeps. The pick keeps the name the replay reads.
  action initPooledOne = {
    nondet pool = Set(Set(1)).oneOf()
    initWith(pool)
  }

  // Thread 1's calling-thread run takes the permit of the pooled system 1,
  // thread 2 waits for it, and thread 1 sleeps: the run holds that one
  // permit, so the sleep hands it to thread 2 (#259). Random traces rarely
  // reach this order; the replay of this step fixes it.
  action stepCallingThreadSleep = {
    nondet t = Set(if (last == TAKEN) 2 else 1).oneOf()
    nondet s = Set(1).oneOf()
    any {
      all { last == 0, callCallingThread(t, s) },
      all { last == TAKEN, call(t, s) },
      all { last == WAITING, sleep(t) },
    }
  }

  // A deadline-bounded wait probe (`Executor::try_lend`, #2008).
  // With `usesTryLend`, the caller never blocks waiting for a permit held by
  // another thread (returns REFUSED immediately when busy, TAKEN when free,
  // REUSED when already held by `t`). With `not(usesTryLend)`, the broken
  // version calls `Executor::lend` (`call`), entering WAITING on a pooled
  // system and stalling past its deadline.
  action deadlineWaitProbeWith(t: int, s: int, usesTryLend: bool): bool =
    if (usesTryLend) all {
      idle(t),
      keepWaits,
      keepFrames,
      keepTaken,
      keepOwners,
      last' = if (held(t, s)) REUSED else if (ownerOf(s) == 0) TAKEN else REFUSED,
      lastThread' = t,
      lastSystem' = s,
    } else call(t, s)

  action tryLendProbe(t: int, s: int): bool = deadlineWaitProbeWith(t, s, true)

  // Thread 1 (pool worker) holds system 1's permit while running a factory,
  // thread 2 (deadline wait) probes system 1, then thread 1 leaves.
  action stepDeadlineWaitWith(usesTryLend: bool): bool = {
    nondet t = Set(if (last == TAKEN) 2 else 1).oneOf()
    nondet s = Set(1).oneOf()
    any {
      all { last == 0, call(t, s) },
      all { last == TAKEN, deadlineWaitProbeWith(t, s, usesTryLend) },
      all { last == REFUSED, leave(t) },
    }
  }

  action stepDeadlineWait = stepDeadlineWaitWith(true)

  action stepDeadlineWaitBlocking = stepDeadlineWaitWith(false)

  action step = {
    nondet t = threads.oneOf()
    any {
      {
        nondet s = systems.oneOf()
        call(t, s)
      },
      {
        nondet s = systems.oneOf()
        callCallingThread(t, s)
      },
      leave(t),
      unwindAll(t),
      sleep(t),
      wake(t),
    }
  }

  // Negative-control step (not connected to `step`): swaps `sleep` for
  // `bugSleepIgnoringCallingThread` so `quint verify --step stepBugSleepIgnoringCallingThread`
  // reproduces the 4-step counterexample from #259 (#1950).
  action stepBugSleepIgnoringCallingThread = {
    nondet t = threads.oneOf()
    any {
      {
        nondet s = systems.oneOf()
        call(t, s)
      },
      {
        nondet s = systems.oneOf()
        callCallingThread(t, s)
      },
      leave(t),
      unwindAll(t),
      bugSleepIgnoringCallingThread(t),
      wake(t),
    }
  }

  // At most one thread drives a system.
  val oneDriver = systems.forall(s => not(held(1, s) and held(2, s)))

  // The owner of a permit is the thread whose record holds it.
  val ownerMatchesRecord = threads.forall(t => systems.forall(s => (ownerOf(s) == t) == held(t, s)))

  // A held permit names a taking frame of its system on the stack.
  val recordNamesATake = threads.forall(t => systems.forall(s => slots.forall(i =>
    takenAtOf(t, s) == i implies (i < depthOf(t) and fTake(t, i) and fSys(t, i) == s)
  )))

  // Every frame on the stack is the take the record names, or a reuse
  // above it.
  val framesMatchRecord = threads.forall(t => systems.forall(s => slots.forall(i =>
    (i < depthOf(t) and fSys(t, i) == s)
      implies (if (fTake(t, i)) takenAtOf(t, s) == i else takenAtOf(t, s) < i)
  )))

  // A read of the dead letters is never refused (#430).
  val deadLettersAnswer = last != READ_REFUSED

  // W1 (#256): a thread waits only while it holds no permit of a system
  // with waiters.
  val waiterHoldsNothing = threads.forall(t => waitOf(t) != 0 implies not(holdsAWaitedPermit(t)))

  // No two threads wait for each other's permits.
  val noWaitCycle = not(w1 != 0 and ownerOf(w1) == 2 and w2 != 0 and ownerOf(w2) == 1)

  // A permit someone waits for is held: the holder hands it over and does
  // not leave it free for a thread that comes later (#256).
  val noFreePermitWithWaiters = systems.forall(s => ownerOf(s) == 0 implies waiterOf(s) == 0)

  // A thread is on the list of the system it waits for, once, and only a
  // system on a pool or held by a calling-thread run has waiters.
  val waitersMatchWaiting = systems.forall(s => threads.forall(t => (waitOf(t) == s) == (waiterOf(s) == t)))
    and systems.forall(s => waiterOf(s) != 0 implies waitedFor(s))

  // Nobody waits for a permit whose holder sleeps: the holder would wake only
  // for work the waiter may be the one to bring (#256).
  val noWaitOnASleeper = threads.forall(t =>
    waitOf(t) != 0 implies sleepOf(ownerOf(waitOf(t))) == 0)

  // A caller is never refused while a calling-thread run of another thread
  // holds the permit and the caller holds no waited permit (#259).
  val callingThreadRunIsWaitedFor = last != CT_REFUSED

  // Only a held permit can be marked as taken by a calling-thread run.
  val ctOwnerHolds = systems.forall(s => isCt(s) implies ownerOf(s) != 0)

  // A deadline-bounded wait on thread 2 never blocks waiting for system 1's
  // permit while a pool worker holds it (#2008).
  val InvDeadlineWaitNeverBlocksOnPermit = w2 == 0 and wt1 == 0

  val invariant = oneDriver and ownerMatchesRecord and recordNamesATake and framesMatchRecord and deadLettersAnswer
    and waiterHoldsNothing and noWaitCycle and noFreePermitWithWaiters and waitersMatchWaiting and noWaitOnASleeper
    and callingThreadRunIsWaitedFor and ctOwnerHolds

  // The runs of `call`, `leave` and `unwindAll` below have a Rust
  // counterpart in crates/fraktor-actor/tests/system_reentry_test.rs that
  // drives the real executor through the same steps. Every run that is not a
  // broken version is replayed step by step against both builds from the
  // fixture tools/no-std-reentry-verify/tests/execution_permit_traces.json
  // (scripts/execution_permit_traces.py), and the broken version of
  // `readDeadLetters` from a fixture of its own.

  // Reentry from receive on the same thread is reused
  // (`run_one_from_receive_delivers_to_another_actor_before_the_receive_returns`).
  run sameThreadReentryIsReusedTest =
    initRefusing.then(call(1, 1)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED)
      .then(leave(1)).expect(o1 == 1)
      .then(leave(1)).expect(o1 == 0)

  // Another thread is refused while the first one drives the system
  // (`another_thread_is_refused_while_a_receive_drives_the_system`).
  run anotherThreadIsRefusedTest =
    initRefusing.then(call(1, 1))
      .then(call(2, 1)).expect(last == REFUSED and o1 == 1 and d2 == 0)

  // A call through another system reaches the first system again
  // (`reentry_through_another_system_reaches_the_first_system_again`).
  run reentryThroughAnotherSystemTest =
    initRefusing.then(call(1, 1)).then(call(1, 2)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED and o1 == 1 and o2 == 1)

  // An unwind gives every permit back, so another thread can take it
  // (`the_system_is_free_again_after_a_nested_call_unwinds`).
  run unwindReturnsThePermitTest =
    initRefusing.then(call(1, 1)).then(call(1, 1)).then(call(1, 2))
      .then(unwindAll(1)).expect(o1 == 0 and o2 == 0)
      .then(call(2, 1)).expect(last == TAKEN)

  // Two threads, each inside its own calls, meet on both systems: a permit
  // given back by a return is taken by the other thread, and each thread
  // keeps reusing only the permits it holds
  // (`the_hold_ends_when_the_call_returns` and
  // `another_context_is_refused_while_a_receive_runs` in
  // tools/no-std-reentry-verify/tests/declared_context.rs).
  run interleavedThreadsTest =
    initRefusing.then(call(1, 1)).expect(last == TAKEN)
      .then(call(1, 2)).expect(last == TAKEN)
      .then(call(2, 2)).expect(last == REFUSED)
      .then(call(2, 1)).expect(last == REFUSED)
      .then(leave(1)).expect(o2 == 0)
      .then(call(2, 2)).expect(last == TAKEN)
      .then(call(1, 1)).expect(last == REUSED)
      .then(call(1, 2)).expect(last == REFUSED)
      .then(call(2, 2)).expect(last == REUSED)
      .then(leave(2)).then(leave(2)).expect(o2 == 0)
      .then(call(1, 2)).expect(last == TAKEN and o1 == 1 and o2 == 1 and invariant)

  // A handle kept from a stopped actor reads the dead letters while another
  // thread drives the system, from its own thread and from the driver
  // (`a_handle_from_a_stopped_actor_reads_dead_letters_on_another_thread`).
  run deadLettersFromAnotherThreadTest =
    initRefusing.then(readDeadLetters(2, 1)).expect(last == READ)
      .then(call(1, 1)).expect(last == TAKEN)
      .then(readDeadLetters(2, 1)).expect(last == READ and o1 == 1)
      .then(readDeadLetters(1, 1)).expect(last == READ)
      .then(leave(1)).expect(o1 == 0 and invariant)

  // The broken version breaks the invariant.
  run bugReadDeadLettersBorrowingTest =
    initRefusing.then(call(1, 1)).then(bugReadDeadLettersBorrowing(2, 1)).expect(not(deadLettersAnswer))

  run publicationSecondLendTest = {
    nondet caller = threads.oneOf()
    val expected = if (caller == 1) REUSED else REFUSED
    initRefusing.then(stepPublicationWith(caller, true)).expect(last == TAKEN)
      .then(stepPublicationWith(caller, true)).expect(last == expected and o1 == 1)
      .then(stepPublicationWith(caller, true)).expect(last == RETURNED and o1 == 0 and invariant)
  }

  // A thread waits for the permit of a system on a pool and is handed it
  // when the holder returns.
  run waitOnAPoolTest =
    initWith(Set(1)).then(call(1, 1)).expect(last == TAKEN)
      .then(call(2, 1)).expect(last == WAITING and w2 == 1 and d2 == 0)
      .then(leave(1)).expect(last == HANDED and o1 == 2 and d2 == 1 and w2 == 0)
      .then(leave(2)).expect(last == RETURNED and o1 == 0 and invariant)

  // W1: a thread that holds a permit is refused instead of waiting, so two
  // threads never wait for each other.
  run aHolderIsRefusedOnAPoolTest =
    initWith(Set(1, 2)).then(call(1, 1)).then(call(2, 2))
      .then(call(1, 2)).expect(last == REFUSED and w1 == 0)
      .then(call(2, 1)).expect(last == REFUSED and w2 == 0 and invariant)

  // The holder that gives the permit back to a waiter cannot take it again
  // ahead of the waiter: it waits behind.
  run theHolderWaitsBehindTheWaiterTest =
    initWith(Set(1)).then(call(1, 1)).then(call(2, 1))
      .then(leave(1)).expect(o1 == 2)
      .then(call(1, 1)).expect(last == WAITING and wt1 == 1)
      .then(leave(2)).expect(last == HANDED and o1 == 1 and invariant)

  // A holder that unwinds hands each permit to its first waiter.
  run anUnwindHandsThePermitOverTest =
    initWith(Set(1)).then(call(1, 1)).then(call(1, 1)).then(call(2, 1))
      .then(unwindAll(1)).expect(last == HANDED and o1 == 2 and d1 == 0 and invariant)

  // A system without a pool still refuses another thread at once.
  run aSystemWithoutAPoolStillRefusesTest =
    initWith(Set(2)).then(call(1, 1))
      .then(call(2, 1)).expect(last == REFUSED and w2 == 0 and invariant)

  // The broken version that waits while holding a permit deadlocks.
  run bugCallWaitingWhileHoldingTest =
    initWith(Set(1, 2)).then(call(1, 1)).then(call(2, 2))
      .then(bugCallWaitingWhileHolding(1, 2)).expect(last == WAITING)
      .then(bugCallWaitingWhileHolding(2, 1)).expect(last == WAITING and not(noWaitCycle))

  // The broken version that leaves a given-back permit free lets a later
  // caller overtake the waiter.
  run bugLeaveBargingTest =
    initWith(Set(1)).then(call(1, 1)).then(call(2, 1))
      .then(bugLeaveBarging(1)).expect(not(noFreePermitWithWaiters))

  // A caller that waits for work gives the permit to a waiter while it
  // sleeps, and waits behind it to take it back.
  run aSleeperGivesThePermitToAWaiterTest =
    initWith(Set(1)).then(call(1, 1)).then(call(2, 1)).expect(last == WAITING)
      .then(sleep(1)).expect(last == SLEPT and o1 == 2 and d1 == 0 and invariant)
      .then(wake(1)).expect(last == WAITING and w1 == 1)
      .then(leave(2)).expect(last == HANDED and o1 == 1 and d1 == 1 and invariant)

  // A thread whose outer call holds a system without waiters sleeps in its
  // inner call into a system with waiters: it gives back only the inner
  // permit, and takes it back on waking.
  run aSleeperKeepsTheOuterPermitOfASystemWithoutWaitersTest =
    initWith(Set(2)).then(call(1, 1)).then(call(1, 2)).then(sleep(1))
      .expect(last == SLEPT and o1 == 1 and o2 == 0 and d1 == 1 and invariant)
      .then(wake(1)).expect(last == TAKEN and o2 == 1 and d1 == 2 and invariant)

  // A sleeper wakes and takes the permit back when no one holds it.
  run aSleeperTakesTheFreePermitBackTest =
    initWith(Set(1)).then(call(1, 1)).then(sleep(1)).expect(o1 == 0)
      .then(wake(1)).expect(last == TAKEN and o1 == 1 and invariant)

  // The broken version sleeps holding the permit, and the waiter waits for
  // a sleeper.
  run bugSleepHoldingStallsTheWaiterTest =
    initWith(Set(1)).then(call(1, 1)).then(bugSleepHolding(1))
      .then(call(2, 1)).expect(last == WAITING and not(noWaitOnASleeper))

  // A thread that slept holding the permit still holds it on wake and can
  // return it afterwards.
  run bugSleepHoldingWakeReusesPermitTest =
    initWith(Set(1)).then(call(1, 1)).then(bugSleepHolding(1))
      .then(wake(1)).expect(last == REUSED and o1 == 1 and w1 == 0 and sl1 == 0 and invariant)
      .then(leave(1)).expect(last == RETURNED and o1 == 0 and invariant)

  // #259: a caller waits while a calling-thread run of another thread holds
  // the permit of a system without a pool, and takes it when the run gives
  // it back.
  run aCallWaitsForACallingThreadRunTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(call(1, 1))
      .then(leave(2))
      .expect(o1 == 1 and not(ct1) and last == HANDED and invariant)

  // A calling-thread run on a system with a pool holds one permit, so it
  // gives it to the waiter when it sleeps (#259).
  run aCallingThreadRunThatSleepsHandsThePermitOverTest =
    initPooledOne
      .then(stepCallingThreadSleep)
      .then(stepCallingThreadSleep)
      .expect(last == WAITING and w2 == 1)
      .then(stepCallingThreadSleep)
      .expect(o1 == 2 and sl1 == 1 and invariant)

  // A calling-thread run finds the permit held by another thread: it takes
  // nothing (#1831).
  run aCallingThreadRunDefersToTheHolderTest =
    initRefusing
      .then(call(1, 1))
      .then(callCallingThread(2, 1))
      .expect(o1 == 1 and last == DEFERRED and invariant)

  // W1: a thread whose calling-thread run holds one permit is refused the
  // other system's permit, held by the other thread's calling-thread run,
  // so the two never wait for each other.
  run callingThreadHoldersAreRefusedTest =
    initRefusing
      .then(callCallingThread(1, 1))
      .then(callCallingThread(2, 2))
      .then(call(1, 2))
      .expect(last == REFUSED and invariant)

  // The broken version is refused while the calling-thread run holds the
  // permit (#259 before the fix).
  run bugCallIgnoringCallingThreadRunTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(bugCallIgnoringCallingThreadRun(1, 1))
      .expect(not(callingThreadRunIsWaitedFor) and not(invariant))

  // The broken version leaves the permit free when the calling-thread run
  // ends, and the waiter never takes it.
  run bugCallingThreadRunLeavesItFreeTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(call(1, 1))
      .then(bugLeaveBarging(2))
      .expect(not(noFreePermitWithWaiters) and not(invariant))

  // Every action of `step` happens within 3 steps.
  run withinThreeStepsCallingThreadTest =
    initRefusing
      .then(callCallingThread(2, 1))
      .then(call(1, 1))
      .then(leave(2))
      .expect(last == HANDED and invariant)

  run withinThreeStepsSleepTest =
    initWith(Set(1))
      .then(call(1, 1))
      .then(sleep(1))
      .then(wake(1))
      .expect(last == TAKEN and invariant)

  run withinThreeStepsUnwindTest =
    initRefusing
      .then(call(1, 1))
      .then(unwindAll(1))
      .expect(last == RETURNED and invariant)

  // The counterexample `quint verify` found at 4 steps: with the broken
  // `canSleep`, a thread sleeps while its calling-thread run holds another
  // permit, and a caller waits for that permit on a sleeper.
  run bugSleepIgnoringCallingThreadTest =
    initWith(Set(2))
      .then(callCallingThread(2, 1))
      .then(callCallingThread(2, 2))
      .then(bugSleepIgnoringCallingThread(2))
      .then(call(1, 1))
      .expect(not(noWaitOnASleeper) and not(invariant))

  // A deadline-bounded start wait probes with `try_lend` while a pool worker
  // holds the permit, so it never blocks and can reach its deadline (#2008).
  run deadlineWaitUsesTryLendTest =
    initPooledOne
      .then(call(1, 1)).expect(last == TAKEN and o1 == 1 and InvDeadlineWaitNeverBlocksOnPermit)
      .then(tryLendProbe(2, 1)).expect(last == REFUSED and o1 == 1 and InvDeadlineWaitNeverBlocksOnPermit and invariant)
      .then(leave(1)).expect(last == RETURNED and o1 == 0 and InvDeadlineWaitNeverBlocksOnPermit and invariant)
      .then(tryLendProbe(2, 1)).expect(last == TAKEN and o1 == 0 and InvDeadlineWaitNeverBlocksOnPermit and invariant)

  // Negative control: probing with blocking `lend` (`call`) on a pooled system
  // while the worker holds the permit violates `InvDeadlineWaitNeverBlocksOnPermit`.
  run bugDeadlineWaitBlocksOnPermitTest =
    initPooledOne
      .then(call(1, 1)).expect(last == TAKEN)
      .then(deadlineWaitProbeWith(2, 1, false)).expect(last == WAITING and not(InvDeadlineWaitNeverBlocksOnPermit))
}
