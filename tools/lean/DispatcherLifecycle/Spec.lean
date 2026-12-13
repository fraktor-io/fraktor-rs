import HeavyQueueGuard
/-
The lifecycle of a thread pool dispatcher's executor, translated from the Quint model
`crates/fraktor-actor/specs/dispatcher_lifecycle.qnt` (#1513). Only the fixed mode is
translated; the broken modes are refuted in `Proofs.lean`.

What is translated:

| `dispatcher_lifecycle.qnt` | here |
|---|---|
| `UNSCHEDULED`, `SCHEDULED`, `RESCHEDULED` | `Schedule` |
| the `step` of an `Outcome` | `Step` |
| `Lifecycle` | `Lifecycle` |
| `attach`, `onIdle`, `detach`, `shutIfIdle`, `timerFired`, `scheduleRefused`, `ensureExecutor`, `terminateLifecycle` | the functions of the same name |
| the variables of the module | `System` |
| `settle`, `arrive`, `use`, `leave`, `fire`, `dropTimer`, `closeScheduler`, `terminate` | `settle`, `Next` |
| `invariant` (`timersMatchSchedule`, `closedIsUnscheduled`, `noShutdownWithInhabitants`, `noCreateWithoutInhabitant`, `noStranded`, `idleExecutorIsScheduled`) | `Invariant` |
| `joinCreation` of the fixed mode of `dispatcher_creation.qnt` | `joinCreation` |

`crates/fraktor-actor/specs/dispatcher_creation.qnt` opens the creation that `ensureExecutor` takes
as one step into the steps of two callers. Its interleavings of threads around the lock are checked
by Quint and replayed by the MBT (`dispatcher_creation_mbt_test.rs`,
`tools/no-std-reentry-verify/tests/dispatcher_creation_racing_mbt.rs`); the one pure decision in
them, what a caller does on finding a creation in flight, is `joinCreation`, proved against
`CreationJoin::of` in `Proofs.lean`.
-/

namespace DispatcherLifecycle.Spec

inductive Schedule where
  | unscheduled
  | scheduled
  | rescheduled
  deriving DecidableEq, Repr

inductive Step where
  | nothing
  | scheduleShutdown
  | shutdownExecutor
  | createExecutor
  deriving DecidableEq, Repr

structure Lifecycle where
  inhabitants : Nat
  schedule : Schedule
  live : Bool
  deriving DecidableEq, Repr

def stay (l : Lifecycle) : Step × Lifecycle := (.nothing, l)

def attach (l : Lifecycle) : Lifecycle := { l with inhabitants := l.inhabitants + 1 }

def onIdle (l : Lifecycle) : Step × Lifecycle :=
  match l.schedule with
  | .unscheduled => (.scheduleShutdown, { l with schedule := .scheduled })
  | .scheduled => (.nothing, { l with schedule := .rescheduled })
  | .rescheduled => (.nothing, l)

def detach (l : Lifecycle) : Step × Lifecycle :=
  if l.inhabitants = 0 then stay l
  else if l.inhabitants = 1 then onIdle { l with inhabitants := 0 }
  else stay { l with inhabitants := l.inhabitants - 1 }

def shutIfIdle (l : Lifecycle) : Step × Lifecycle :=
  if l.inhabitants = 0 ∧ l.live = true then (.shutdownExecutor, { l with live := false })
  else stay l

def timerFired (l : Lifecycle) : Step × Lifecycle :=
  match l.schedule with
  | .scheduled => shutIfIdle { l with schedule := .unscheduled }
  | .rescheduled => (.scheduleShutdown, { l with schedule := .scheduled })
  | .unscheduled => stay l

def scheduleRefused (l : Lifecycle) : Step × Lifecycle := shutIfIdle { l with schedule := .unscheduled }

def ensureExecutor (l : Lifecycle) : Step × Lifecycle :=
  if l.inhabitants = 0 then stay l
  else if l.live = true then stay l
  else (.createExecutor, { l with live := true })

def terminateLifecycle (l : Lifecycle) : Step × Lifecycle :=
  if l.live = true then (.shutdownExecutor, { l with live := false }) else stay l

/-- Where a caller that finds a creation in flight goes in the fixed mode: `waiting` on a host
that can block it, `racing` on one that cannot. -/
inductive JoinStep where
  | waiting
  | racing
  deriving DecidableEq, Repr

def joinCreation (waits : Bool) : JoinStep := if waits then .waiting else .racing

/-- The variables of `dispatcher_lifecycle.qnt` (the fixed mode; `shutdowns` is a counter the
invariant does not read). -/
structure System where
  life : Lifecycle
  timers : Nat
  schedulerOpen : Bool
  badShutdown : Bool
  badCreate : Bool
  stranded : Bool

/-- `settle(o, timersLeft, open, forced)`: applies an outcome, and the timer a
`ScheduleShutdown` asks for, which a closed scheduler refuses. -/
def settle (s : System) (o : Step × Lifecycle) (timersLeft : Nat) (isOpen forced : Bool) : System :=
  let refused := if o.1 = .scheduleShutdown ∧ isOpen = false then scheduleRefused o.2 else stay o.2
  let shut := o.1 = .shutdownExecutor ∨ refused.1 = .shutdownExecutor
  { life := refused.2
    timers := if o.1 = .scheduleShutdown ∧ isOpen = true then timersLeft + 1 else timersLeft
    schedulerOpen := isOpen
    badShutdown := s.badShutdown || decide (shut ∧ forced = false ∧ refused.2.inhabitants > 0)
    badCreate := s.badCreate || decide (o.1 = .createExecutor ∧ o.2.inhabitants = 0)
    stranded := s.stranded }

/-- `use`: an inhabitant asks for the executor. -/
def useExecutor (s : System) : System :=
  let o := ensureExecutor s.life
  { s with
    life := o.2
    badCreate := s.badCreate || decide (o.1 = .createExecutor ∧ o.2.inhabitants = 0)
    stranded := s.stranded || !o.2.live }

/-- The `step` of `dispatcher_lifecycle.qnt` (the bound on the inhabitants is left out: the
invariant holds without it). -/
inductive Next : System → System → Prop where
  | arrive (s : System) :
      Next s (settle s (stay (attach s.life)) s.timers s.schedulerOpen false)
  | use (s : System) (h : s.life.inhabitants > 0) : Next s (useExecutor s)
  | leave (s : System) (h : s.life.inhabitants > 0) :
      Next s (settle s (detach s.life) s.timers s.schedulerOpen false)
  | fire (s : System) (n : Nat) (h : s.timers = n + 1) :
      Next s (settle s (timerFired s.life) n s.schedulerOpen false)
  | dropTimer (s : System) (n : Nat) (h : s.timers = n + 1) :
      Next s (settle s (scheduleRefused s.life) n false false)
  | closeWithTimer (s : System) (n : Nat) (hOpen : s.schedulerOpen = true) (h : s.timers = n + 1) :
      Next s (settle s (timerFired s.life) n false false)
  | closeIdle (s : System) (hOpen : s.schedulerOpen = true) (h : s.timers = 0) :
      Next s (settle s (stay s.life) 0 false false)
  | terminate (s : System) (hClosed : s.schedulerOpen = false) :
      Next s (settle s (terminateLifecycle s.life) s.timers false true)

/-- `init` of the fixed mode. -/
def init : System :=
  { life := { inhabitants := 0, schedule := .unscheduled, live := false }
    timers := 0, schedulerOpen := true, badShutdown := false, badCreate := false, stranded := false }

/-- `invariant` of `dispatcher_lifecycle.qnt`, without the bound on the inhabitants. -/
def Invariant (s : System) : Prop :=
  ((s.life.schedule = .unscheduled ↔ s.timers = 0) ∧ s.timers ≤ 1) ∧
  (s.schedulerOpen = true ∨ s.life.schedule = .unscheduled) ∧
  s.badShutdown = false ∧
  s.badCreate = false ∧
  s.stranded = false ∧
  ((s.life.inhabitants = 0 ∧ s.life.live = true) →
    (s.schedulerOpen = true ∧ s.life.schedule ≠ .unscheduled))

end DispatcherLifecycle.Spec
