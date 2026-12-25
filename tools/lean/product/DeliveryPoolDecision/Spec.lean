/-! Pure scheduling decisions of the standard-library ask deadline delivery pool,
translated from `crates/actor/adaptor-std/specs/interface/std_deadline_timer_contract.qnt` (#163).

What is translated:

| `std_deadline_timer.qnt` | here |
|---|---|
| `PoolDecision` | `Decision` |
| `decidePoolSubmit` | `decidePoolSubmit` |
| `decidePoolSpawnFailure` | `decidePoolSpawnFailure` |
| `shouldRetirePoolWorker` | `shouldRetirePoolWorker` |
| `deliveryNeverWaits` (spawn failure with 0 live workers runs inline) | `NoStrandedQueueOnSpawnFailure` |
-/

namespace DeliveryPoolDecision.Spec

/-- The five outcomes of `PoolDecision` in `std_deadline_timer.qnt`. -/
inductive Decision where
  | notifyIdle
  | spawnWorker
  | runInline
  | notifyExisting
  | done
  deriving DecidableEq, Repr

/-- `decidePoolSubmit` from `crates/actor/adaptor-std/specs/interface/std_deadline_timer_contract.qnt`. -/
def decidePoolSubmit (queueLen idleWorkers : Nat) : Decision :=
  if queueLen == 0 then .done
  else if idleWorkers ≥ queueLen then .notifyIdle
  else .spawnWorker

/-- `decidePoolSpawnFailure` from `crates/actor/adaptor-std/specs/interface/std_deadline_timer_contract.qnt`. -/
def decidePoolSpawnFailure (queueLen totalWorkers : Nat) : Decision :=
  if queueLen == 0 then .done
  else if totalWorkers == 0 then .runInline
  else .notifyExisting

/-- `shouldRetirePoolWorker` from `crates/actor/adaptor-std/specs/interface/std_deadline_timer_contract.qnt`. -/
def shouldRetirePoolWorker (queueLen totalWorkers minIdleWorkers : Nat) (timedOut : Bool) : Bool :=
  queueLen == 0 && timedOut && decide (totalWorkers > minIdleWorkers)

/-- After a spawn failure, a non-empty queue with zero live workers must run inline. -/
def NoStrandedQueueOnSpawnFailure (queueLen totalWorkers : Nat) (d : Decision) : Prop :=
  queueLen > 0 → totalWorkers = 0 → d = .runInline

/-- Stopping inline recovery after a spawn failure implies either the queue is empty
or at least one live worker remains to drain it. -/
def StopImpliesEmptyOrLiveWorker (queueLen totalWorkers : Nat) (d : Decision) : Prop :=
  d ≠ .runInline → queueLen = 0 ∨ totalWorkers > 0

end DeliveryPoolDecision.Spec
