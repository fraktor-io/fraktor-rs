/-
What a caller that waits for the end of a system does next, translated from the Quint models
`crates/actor/kernel/specs/impl/system_end_waits_impl.qnt` (#2480) and
`crates/actor/kernel/specs/impl/pool_drain_idle_impl.qnt` (#2242, #2486).

What is translated:

| Quint | here |
|---|---|
| `"DrainQueued"`, `"WaitForWorkers"`, `"Redrive"`, `"Idle"` | `Action` |
| the input of `PoolDrainDecision::decide`, of which each model has a part | `Look` |
| `decide` of `system_end_waits.qnt` | `decideEndWait` |
| `decidePoolDrain("fixed", ...)` of `pool_drain_idle.qnt` | `decidePoolDrain` |
| `staysToTheEnd`, `callerReturned implies ...` | `IdleIffNothingLeft` |
| `neverWaitsForItself` | `NeverWaitsInsideOwnWork` |
| `sleeperIsWoken`: whoever is waited for exists | `WaitsOnlyForOthers` |
| a caller does not drive while another context holds the end (#2486) | `NeverDrivesForAHolder` |
| work that waits for the caller is done first | `DrainWhenWorkWaits` |
| what ended since the last drive is driven on | `RedriveWhenDue` |
-/

namespace PoolDrain.Spec

/-- The four outcomes of the decision in both models. -/
inductive Action where
  | drainQueued
  | waitForWorkers
  | redrive
  | idle
  deriving DecidableEq, Repr

/-- One look of the caller at what is left. -/
structure Look where
  workWaits : Bool
  insideOwnWork : Bool
  liveWork : Nat
  inFlightWorkers : Nat
  deferredCompletions : Nat
  endHeld : Bool
  endLeft : Bool
  endDue : Bool
  completedSinceDrive : Bool

/-- Another context still has something to do for the end. -/
def Look.OthersAtWork (l : Look) : Prop :=
  l.liveWork > 0 ∨ l.inFlightWorkers > 0 ∨ l.deferredCompletions > 0 ∨ l.endHeld = true

/-- The decision for a whole look. -/
def decide (l : Look) : Action :=
  if l.workWaits then .drainQueued
  else if l.endLeft then .redrive
  else if l.insideOwnWork then .idle
  else if l.liveWork > 0 || l.inFlightWorkers > 0 || l.deferredCompletions > 0 || l.endHeld then
    .waitForWorkers
  else if l.endDue || l.completedSinceDrive then .redrive
  else .idle

/-- `decide` of `crates/actor/kernel/specs/impl/system_end_waits_impl.qnt`, which has no internal tasks and
no deferred completions. -/
def decideEndWait
    (workWaits endLeft insideOwnWork : Bool) (liveWork : Nat) (endHeld endDue : Bool) : Action :=
  if workWaits then .drainQueued
  else if endLeft then .redrive
  else if insideOwnWork then .idle
  else if liveWork > 0 || endHeld then .waitForWorkers
  else if endDue then .redrive
  else .idle

/-- `decidePoolDrain("fixed", ...)` of `crates/actor/kernel/specs/impl/pool_drain_idle_impl.qnt`, for a
caller outside the system's own work while no run is live. -/
def decidePoolDrain
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive endMovesElsewhere : Bool) : Action :=
  if !queueEmpty then .drainQueued
  else if inFlightWorkers > 0 then .waitForWorkers
  else if deferredCompletions > 0 then .waitForWorkers
  else if endMovesElsewhere then .waitForWorkers
  else if workerCompletedSinceDrive then .redrive
  else .idle

/-- The caller returns if and only if no work waits for it, no call has left the end behind, and it
is inside its own work or nobody has anything left to do for the end. -/
def IdleIffNothingLeft (l : Look) (a : Action) : Prop :=
  a = .idle ↔
    (l.workWaits = false ∧ l.endLeft = false ∧
      (l.insideOwnWork = true ∨
        (¬ l.OthersAtWork ∧ l.endDue = false ∧ l.completedSinceDrive = false)))

/-- A caller inside its own work never sleeps: that work goes on only after the caller returns. -/
def NeverWaitsInsideOwnWork (l : Look) (a : Action) : Prop :=
  l.insideOwnWork = true → a ≠ .waitForWorkers

/-- The caller sleeps only while another context has something to do for the end, and every such
context wakes it. -/
def WaitsOnlyForOthers (l : Look) (a : Action) : Prop :=
  a = .waitForWorkers → l.insideOwnWork = false ∧ l.OthersAtWork

/-- While another context holds the end, the caller drives it only for what an unwound call has
left, so it never looks for work over and over (#2486). -/
def NeverDrivesForAHolder (l : Look) (a : Action) : Prop :=
  l.endHeld = true → l.endLeft = false → a ≠ .redrive

/-- Work that waits for the caller is done before anything else. -/
def DrainWhenWorkWaits (l : Look) (a : Action) : Prop :=
  l.workWaits = true → a = .drainQueued

/-- When nobody else has anything to do, what has ended since the last drive lets the caller drive
the end on, and the caller does not return before that. -/
def RedriveWhenDue (l : Look) (a : Action) : Prop :=
  l.workWaits = false → l.insideOwnWork = false → ¬ l.OthersAtWork →
    (l.endDue = true ∨ l.completedSinceDrive = true) → a = .redrive

end PoolDrain.Spec
