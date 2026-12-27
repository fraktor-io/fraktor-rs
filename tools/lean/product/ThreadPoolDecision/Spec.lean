/-! How a thread pool counts its threads, and what it decides from that, translated from
`crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt` (#2399).

What is translated:

| `std_thread_pool_contract.qnt` | here |
|---|---|
| `poolSize`, `vacant` | `Count` |
| what `growWith`, `runsTask`, `looks`, and `panics` do to them | `Count.added`, `Count.occupied`, `Count.vacated`, `Count.removed` |
| `mayExpire`, `isFull`, `limitOf`, `boundedSubmitOutcome`, `lookOutcome` | the same names |
| the sections of the lock, for any number of threads and tasks | `Pool`, `Step` |
| `countsMatch`, `withinLimits`, `queueHasThread`, `growsBeforeQueueing` | `Sound` |
-/

namespace ThreadPoolDecision.Spec

/-- `poolSize` and `vacant`: the threads of a pool, and those that run no task. -/
structure Count where
  size : Nat
  vacant : Nat

/-- A thread has started. -/
def Count.added (c : Count) : Count := ⟨c.size + 1, c.vacant + 1⟩

/-- A vacant thread begins a task. -/
def Count.occupied (c : Count) : Count := ⟨c.size, c.vacant - 1⟩

/-- The task of a thread has ended. -/
def Count.vacated (c : Count) : Count := ⟨c.size, c.vacant + 1⟩

/-- A vacant thread ends. -/
def Count.removed (c : Count) : Count := ⟨c.size - 1, c.vacant - 1⟩

/-- `mayExpire`. -/
def mayExpire (size core : Nat) (coreTimeout : Bool) : Bool := coreTimeout || decide (size > core)

/-- `isFull`. -/
def isFull (vacant : Nat) : Bool := decide (vacant = 0)

/-- `limitOf`: the most threads of a pool whose queue takes every task. -/
def limitOf (core : Nat) : Nat := if core = 0 then 1 else core

/-- Pure submission outcome (`boundedSubmitOutcome` in
`crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt`,
Pekko `AbstractDispatcher.scala:567-593`, `ThreadPoolBuilder.scala:316-321`). -/
inductive SubmitOutcome where
  | rejected
  | startThread
  | queueAndStartThread
  | queue
  | runOnCaller
  deriving DecidableEq, Repr

/-- Whether the queue takes one more task (`queueCap = none` is `task-queue-size = -1`). -/
def hasRoom (queued : Nat) (queueCap : Option Nat) : Bool :=
  match queueCap with
  | none => true
  | some cap => decide (queued < cap)

/-- `boundedSubmitOutcome`. Below the core a task gets a thread of its own. After that it goes
to the queue, where a pool without a thread starts one for it (#2629). -/
def boundedSubmitOutcome
    (closed : Bool) (size core maxPool queued : Nat) (queueCap : Option Nat) : SubmitOutcome :=
  if closed then .rejected
  else if size < core then .startThread
  else if hasRoom queued queueCap then
    if size = 0 then .queueAndStartThread else .queue
  else if size < maxPool then .startThread
  else .runOnCaller

/-- What a vacant thread does that looks for a task. -/
inductive LookOutcome where
  | run
  | finish
  | sleepForKeepAlive
  | sleep
  deriving DecidableEq, Repr

/-- `lookOutcome`. -/
def lookOutcome (waits closed timedOut : Bool) (size core : Nat) (coreTimeout : Bool) :
    LookOutcome :=
  if waits then .run
  else if closed || (timedOut && mayExpire size core coreTimeout) then .finish
  else if mayExpire size core coreTimeout then .sleepForKeepAlive
  else .sleep

/-- Thread upper bound for bounded or unbounded pools (`threadLimit` in
`crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt`). -/
def effectiveLimit (core maxPool : Nat) (queueCap : Option Nat) : Nat :=
  match queueCap with
  | none => limitOf core
  | some _ => max (limitOf core) maxPool

/-! ### A pool of any size

The model has at most three threads and seven tasks. Here both are arbitrary. A `Step` is one
section of the pool's lock. -/

structure Pool where
  count : Count
  /-- Threads that run a task. -/
  busy : Nat
  /-- Threads that run none. -/
  idle : Nat
  /-- Tasks in the queue. -/
  queued : Nat
  /-- Whether tasks wait since the operating system refused a thread. -/
  leftBehind : Bool

/-- The sections of the lock. A task that panics is `finishes`, because the thread that
comes next counts as the one it replaces. An `execute` that hands its task back, because the
operating system refused the thread for it, changes nothing here, and so is no step. -/
inductive Step (core : Nat) (coreTimeout : Bool) : Pool → Pool → Prop
  /-- `execute` starts a thread for its task. -/
  | grows (p : Pool)
      (o : boundedSubmitOutcome false p.count.size core (limitOf core) p.queued none
        = .startThread) :
      Step core coreTimeout p { p with count := p.count.added, idle := p.idle + 1 }
  /-- `execute` queues its task and starts a thread, which has no task of its own. -/
  | queuesAndGrows (p : Pool)
      (o : boundedSubmitOutcome false p.count.size core (limitOf core) p.queued none
        = .queueAndStartThread) :
      Step core coreTimeout p
        { p with count := p.count.added, idle := p.idle + 1, queued := p.queued + 1 }
  /-- `execute` queues its task, and the operating system refuses the thread. The task stays. -/
  | keeps (p : Pool)
      (o : boundedSubmitOutcome false p.count.size core (limitOf core) p.queued none
        = .queueAndStartThread) :
      Step core coreTimeout p { p with queued := p.queued + 1, leftBehind := true }
  /-- `execute` queues its task. -/
  | queues (p : Pool)
      (o : boundedSubmitOutcome false p.count.size core (limitOf core) p.queued none = .queue) :
      Step core coreTimeout p { p with queued := p.queued + 1 }
  /-- A thread begins the task it was started for. -/
  | begins (p : Pool) (i : p.idle > 0) :
      Step core coreTimeout p
        { p with count := p.count.occupied, busy := p.busy + 1, idle := p.idle - 1 }
  /-- A thread takes the oldest task of the queue. -/
  | takes (p : Pool) (i : p.idle > 0) (w : p.queued > 0) :
      Step core coreTimeout p
        { p with count := p.count.occupied, busy := p.busy + 1, idle := p.idle - 1,
                 queued := p.queued - 1,
                 leftBehind := p.leftBehind && decide (p.queued - 1 > 0) }
  /-- The task of a thread ends. -/
  | finishes (p : Pool) (b : p.busy > 0) :
      Step core coreTimeout p
        { p with count := p.count.vacated, busy := p.busy - 1, idle := p.idle + 1 }
  /-- A task panics, and the operating system refuses the thread that comes next. -/
  | shrinks (p : Pool) (b : p.busy > 0) :
      Step core coreTimeout p
        { p with count := p.count.vacated.removed, busy := p.busy - 1,
                 leftBehind := decide (p.queued > 0) }
  /-- The time of an idle thread is over. -/
  | expires (p : Pool) (i : p.idle > 0) (e : p.queued = 0)
      (m : mayExpire p.count.size core coreTimeout = true) :
      Step core coreTimeout p { p with count := p.count.removed, idle := p.idle - 1 }
  /-- An idle thread ends after the shutdown. -/
  | ends (p : Pool) (i : p.idle > 0) (e : p.queued = 0) :
      Step core coreTimeout p { p with count := p.count.removed, idle := p.idle - 1 }

/-- The states that a new pool reaches. -/
inductive Reachable (core : Nat) (coreTimeout : Bool) : Pool → Prop
  | new : Reachable core coreTimeout ⟨⟨0, 0⟩, 0, 0, 0, false⟩
  | step {p q : Pool} (r : Reachable core coreTimeout p) (s : Step core coreTimeout p q) :
      Reachable core coreTimeout q

/-- What every step keeps. -/
structure Sound (core : Nat) (p : Pool) : Prop where
  /-- `countsMatch`. -/
  size_matches : p.count.size = p.busy + p.idle
  vacant_matches : p.count.vacant = p.idle
  /-- `withinLimits`. -/
  within_limits : p.count.size ≤ limitOf core
  /-- `queueHasThread`. -/
  queue_has_thread : p.queued = 0 ∨ p.count.size > 0 ∨ p.leftBehind = true
  /-- `growsBeforeQueueing`. -/
  grows_before_queueing : p.queued = 0 ∨ core ≤ p.count.size ∨ p.leftBehind = true

end ThreadPoolDecision.Spec
