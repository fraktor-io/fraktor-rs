import HeavyQueueGuard
/-
The state machine of the classic circuit breaker, translated from
`crates/fraktor-actor/specs/circuit_breaker.qnt` (#1775): its pure defs `enter`, `transition`,
`tripsAt`, `callSucceeds`, `callFails`, `admits`, the probe taking of `admit`,
`advanceResetTimeout` and `remainingAfter`, and the `resetTimerFires` step. The listener counters,
calls and timers of the model are left to Quint and the Rust MBT.
-/

namespace CircuitBreaker.Spec

inductive Phase where
  | closed
  | opened
  | halfOpen
  deriving DecidableEq, Repr

structure Machine where
  maxFailures : Nat
  phase : Phase
  failureCount : Nat
  probeAvailable : Bool
  deriving DecidableEq, Repr

/-- `enter(b, target)`: Closed starts the count again, HalfOpen makes the probe available. -/
def enter (m : Machine) (target : Phase) : Machine :=
  match target with
  | .closed => { m with phase := .closed, failureCount := 0 }
  | .opened => { m with phase := .opened }
  | .halfOpen => { m with phase := .halfOpen, probeAvailable := true }

/-- `transition(b, from, target)`, returning the entered state the listeners hear of. -/
def transition (m : Machine) («from» target : Phase) : Option Phase × Machine :=
  if m.phase = «from» then (some target, enter m target) else (none, m)

/-- `tripsAt(count, maxFailures)`. -/
def tripsAt (count maxFailures : Nat) : Bool := decide (count = maxFailures)

/-- `callSucceeds(b, origin)`. -/
def callSucceeds (m : Machine) (origin : Phase) : Option Phase × Machine :=
  match origin with
  | .closed => (none, { m with failureCount := 0 })
  | .halfOpen => transition m .halfOpen .closed
  | .opened => (none, m)

/-- `callFails(b, origin)`. -/
def callFails (m : Machine) (origin : Phase) : Option Phase × Machine :=
  match origin with
  | .closed =>
    let counted := { m with failureCount := m.failureCount + 1 }
    if tripsAt counted.failureCount m.maxFailures then transition counted .closed .opened
    else (none, counted)
  | .halfOpen => transition m .halfOpen .opened
  | .opened => (none, m)

/-- `admits(phase, probeAvailable)`. -/
def admits (phase : Phase) (probeAvailable : Bool) : Bool :=
  match phase with
  | .closed => true
  | .halfOpen => probeAvailable
  | .opened => false

/-- The breaker part of `invoke`: whether the call runs, and the half-open probe taken by `admit`. -/
def admit (m : Machine) : Bool × Machine :=
  if admits m.phase m.probeAvailable then
    (true, if m.phase = .halfOpen then { m with probeAvailable := false } else m)
  else (false, m)

/-- The breaker part of `resetTimerFires`. -/
def resetTimeoutElapsed (m : Machine) : Option Phase × Machine :=
  transition m .opened .halfOpen

/-- `advanceResetTimeout(current, candidate, maxReset)`. -/
def advanceResetTimeout (current candidate maxReset : Nat) : Nat :=
  if maxReset ≤ candidate then current else candidate

/-- `remainingAfter(current, elapsed)`. -/
def remainingAfter (current elapsed : Nat) : Nat :=
  if current ≤ elapsed then 0 else current - elapsed

/-- `closedBelowMax`. -/
def ClosedBelowMax (m : Machine) : Prop :=
  m.phase = .closed → m.failureCount < m.maxFailures

end CircuitBreaker.Spec
