/-! How a thread pool counts its threads, and what it decides from that, translated from
`crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt` (#2399).

What is translated:

| `std_thread_pool_contract.qnt` | here |
|---|---|
| `poolSize`, `vacant` | `Count` |
| what `growWith`, `runsTask`, `looks`, and `panics` do to them | `Count.added`, `Count.occupied`, `Count.vacated`, `Count.removed` |
| `startsThread`, `mayExpire`, `isFull`, `limitOf`, `boundedSubmitOutcome` | the same names |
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

/-- `startsThread`. -/
def startsThread (size core : Nat) : Bool := decide (size < core) || decide (size = 0)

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
  | queue
  | runOnCaller
  deriving DecidableEq, Repr

/-- `boundedSubmitOutcome` (`queueCap = none` represents unbounded `task-queue-size = -1`). -/
def boundedSubmitOutcome
    (closed : Bool) (size core maxPool queued : Nat) (queueCap : Option Nat) : SubmitOutcome :=
  if closed then .rejected
  else if startsThread size core then .startThread
  else match queueCap with
    | none => .queue
    | some cap =>
      if queued < cap then .queue
      else if size < maxPool then .startThread
      else .runOnCaller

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
  /-- Whether tasks wait since the operating system refused the thread after a panic. -/
  leftBehind : Bool

/-- The sections of the lock. A task that panics is `finishes`, because the thread that
comes next counts as the one it replaces. An `execute` whose thread is refused changes
nothing here, and so is no step. -/
inductive Step (core : Nat) (coreTimeout : Bool) : Pool → Pool → Prop
  /-- `execute` starts a thread for its task. -/
  | grows (p : Pool) (s : startsThread p.count.size core = true) :
      Step core coreTimeout p { p with count := p.count.added, idle := p.idle + 1 }
  /-- `execute` queues its task. -/
  | queues (p : Pool) (s : startsThread p.count.size core = false) :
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
