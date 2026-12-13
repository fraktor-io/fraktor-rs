import HeavyQueueGuard
/-
Proofs about `PoolDrainDecision::decide`
(`crates/fraktor-actor-kernel-domain/src/executor/pool_drain_decision.rs`, #2242, #2486),
against the Spec translated from `crates/fraktor-actor/specs/pool_drain_idle.qnt`:

| `pool_drain_idle.qnt` | theorem |
|---|---|
| `decidePoolDrain("fixed", ...)` | `decide_refines` |
| `callerReturned implies (queueLen == 0 and inFlight == 0 and deferred == 0)` and `callerReturned implies not(otherMoving)` | `idle_iff_drained` |
| in-flight worker prevents idle | `wait_when_in_flight` |
| deferred completion prevents idle | `wait_when_deferred` |
| worker completion since drive forces redrive | `redrive_when_stale` |
| an end another context moves on forces redrive | `redrive_when_end_moves_elsewhere` |
| non-empty queue drains queued | `drain_when_not_empty` |
| Rust-level safety corollary | `rust_never_idle_while_in_flight_or_stale` |
-/
import RestartHistory.Funs
import PoolDrain.Spec

namespace PoolDrain.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustDecision := executor.pool_drain_decision.PoolDrainDecision

/-- Abstraction map from Aeneas-extracted `PoolDrainDecision` to `Spec.Action`. -/
def absDecision : RustDecision → PoolDrain.Spec.Action
  | .DrainQueued => .drainQueued
  | .WaitForWorkers => .waitForWorkers
  | .Redrive => .redrive
  | .Idle => .idle

theorem decide_refines
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Std.Usize)
    (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    ∃ d,
      executor.pool_drain_decision.PoolDrainDecision.decide
        queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive endMovesElsewhere = ok d ∧
      absDecision d =
        PoolDrain.Spec.decidePoolDrain
          queueEmpty inFlightWorkers.val deferredCompletions.val workerCompletedSinceDrive
          endMovesElsewhere := by
  unfold executor.pool_drain_decision.PoolDrainDecision.decide
  unfold PoolDrain.Spec.decidePoolDrain
  cases queueEmpty
  · simp [absDecision]
  · by_cases hInFlight : inFlightWorkers > 0#usize
    · have hVal : inFlightWorkers.val > 0 := by scalar_tac
      simp [hInFlight, hVal, absDecision]
    · have hVal : ¬ (inFlightWorkers.val > 0) := by scalar_tac
      by_cases hDef : deferredCompletions > 0#usize
      · have hDefVal : deferredCompletions.val > 0 := by scalar_tac
        simp [hInFlight, hVal, hDef, hDefVal, absDecision]
      · have hDefVal : ¬ (deferredCompletions.val > 0) := by scalar_tac
        cases workerCompletedSinceDrive <;> cases endMovesElsewhere <;>
          simp [hInFlight, hVal, hDef, hDefVal, absDecision]

theorem idle_iff_drained
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    PoolDrain.Spec.IdleIffDrained
      queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive endMovesElsewhere
      (PoolDrain.Spec.decidePoolDrain
        queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive
        endMovesElsewhere) := by
  unfold PoolDrain.Spec.IdleIffDrained PoolDrain.Spec.decidePoolDrain
  cases queueEmpty
  · simp
  · by_cases hIn : inFlightWorkers > 0
    · simp [hIn]; omega
    · by_cases hDef : deferredCompletions > 0
      · simp [hIn, hDef]; omega
      · cases workerCompletedSinceDrive <;> cases endMovesElsewhere
        · simp [hIn, hDef]; omega
        · simp [hIn, hDef]
        · simp [hIn, hDef]
        · simp [hIn, hDef]

theorem wait_when_in_flight
    (inFlightWorkers deferredCompletions : Nat) (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    PoolDrain.Spec.WaitWhenInFlight inFlightWorkers
      (PoolDrain.Spec.decidePoolDrain
        true inFlightWorkers deferredCompletions workerCompletedSinceDrive endMovesElsewhere) := by
  intro hPos
  unfold PoolDrain.Spec.decidePoolDrain
  simp [hPos]

theorem wait_when_deferred
    (inFlightWorkers deferredCompletions : Nat) (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    PoolDrain.Spec.WaitWhenDeferred deferredCompletions
      (PoolDrain.Spec.decidePoolDrain
        true inFlightWorkers deferredCompletions workerCompletedSinceDrive endMovesElsewhere) := by
  intro hPos
  unfold PoolDrain.Spec.decidePoolDrain
  by_cases hIn : inFlightWorkers > 0 <;> simp [hIn, hPos]

theorem redrive_when_stale (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    PoolDrain.Spec.RedriveWhenStale workerCompletedSinceDrive
      (PoolDrain.Spec.decidePoolDrain true 0 0 workerCompletedSinceDrive endMovesElsewhere) := by
  intro hStale
  subst hStale
  rfl

theorem redrive_when_end_moves_elsewhere (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    PoolDrain.Spec.RedriveWhenEndMovesElsewhere endMovesElsewhere
      (PoolDrain.Spec.decidePoolDrain true 0 0 workerCompletedSinceDrive endMovesElsewhere) := by
  intro hMoving
  subst hMoving
  cases workerCompletedSinceDrive <;> rfl

theorem drain_when_not_empty
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Nat)
    (workerCompletedSinceDrive endMovesElsewhere : Bool) :
    PoolDrain.Spec.DrainWhenNotEmpty queueEmpty
      (PoolDrain.Spec.decidePoolDrain
        queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive
        endMovesElsewhere) := by
  intro hFalse
  subst hFalse
  rfl

theorem rust_never_idle_while_in_flight_or_stale
    (queueEmpty : Bool) (inFlightWorkers deferredCompletions : Std.Usize)
    (workerCompletedSinceDrive endMovesElsewhere : Bool)
    (h : inFlightWorkers.val > 0 ∨ deferredCompletions.val > 0 ∨ workerCompletedSinceDrive = true ∨
      endMovesElsewhere = true) :
    executor.pool_drain_decision.PoolDrainDecision.decide
      queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive endMovesElsewhere
      ≠ ok .Idle := by
  obtain ⟨d, hd, habs⟩ :=
    decide_refines queueEmpty inFlightWorkers deferredCompletions workerCompletedSinceDrive
      endMovesElsewhere
  rw [hd]
  intro hEq
  have hIdle : d = .Idle := by simpa using hEq
  subst hIdle
  have hIff := (idle_iff_drained
    queueEmpty inFlightWorkers.val deferredCompletions.val workerCompletedSinceDrive
    endMovesElsewhere).mp
  have hDrained := hIff habs.symm
  rcases h with hIn | hDef | hStale | hMoving
  · omega
  · omega
  · simp [hStale] at hDrained
  · simp [hMoving] at hDrained

end PoolDrain.Proofs
