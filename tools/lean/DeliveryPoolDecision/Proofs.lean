import HeavyQueueGuard
import DeliveryPoolDecision.Generated
import DeliveryPoolDecision.Spec

/-! Refinement and liveness proofs for
`crates/fraktor-actor-adaptor-std/src/delivery_pool_decision.rs` (#163).

Source of specification (Quint):
`crates/fraktor-actor-adaptor-std/specs/std_deadline_timer.qnt`
(`decidePoolSubmit`, `decidePoolSpawnFailure`, `shouldRetirePoolWorker`,
`deliveryNeverWaits`, `SpawnFailStalls`). -/

namespace DeliveryPoolDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_adaptor_std
open DeliveryPoolDecision.Spec

/-- Bridge from extracted Rust `DeliveryPoolDecision` to Quint-translated `Spec.Decision`. -/
def toSpec : delivery_pool_decision.DeliveryPoolDecision → Decision
  | .NotifyIdle => .notifyIdle
  | .SpawnWorker => .spawnWorker
  | .RunInline => .runInline
  | .NotifyExisting => .notifyExisting
  | .Done => .done

/-- `DeliveryPoolDecision::on_submit` refines `decidePoolSubmit`. -/
theorem on_submit_spec (queue_len idle_workers : Std.Usize) :
    delivery_pool_decision.DeliveryPoolDecision.on_submit queue_len idle_workers
      ⦃ r => toSpec r = decidePoolSubmit queue_len.val idle_workers.val ⦄ := by
  unfold delivery_pool_decision.DeliveryPoolDecision.on_submit decidePoolSubmit
  split
  · rename_i hq
    have hq0 : queue_len.val = 0 := by scalar_tac
    simp [WP.spec_ok, toSpec, hq0]
  · rename_i hq
    have hqne : queue_len.val ≠ 0 := by scalar_tac
    split
    · rename_i hge
      have hge' : idle_workers.val ≥ queue_len.val := by scalar_tac
      simp [WP.spec_ok, toSpec, hqne, hge']
    · rename_i hlt
      have hlt' : ¬ (idle_workers.val ≥ queue_len.val) := by scalar_tac
      simp [WP.spec_ok, toSpec, hqne, hlt']

/-- `DeliveryPoolDecision::on_spawn_failure` refines `decidePoolSpawnFailure`. -/
theorem on_spawn_failure_spec (queue_len total_workers : Std.Usize) :
    delivery_pool_decision.DeliveryPoolDecision.on_spawn_failure queue_len total_workers
      ⦃ r => toSpec r = decidePoolSpawnFailure queue_len.val total_workers.val ⦄ := by
  unfold delivery_pool_decision.DeliveryPoolDecision.on_spawn_failure decidePoolSpawnFailure
  split
  · rename_i hq
    have hq0 : queue_len.val = 0 := by scalar_tac
    simp [WP.spec_ok, toSpec, hq0]
  · rename_i hq
    have hqne : queue_len.val ≠ 0 := by scalar_tac
    split
    · rename_i ht
      have ht0 : total_workers.val = 0 := by scalar_tac
      simp [WP.spec_ok, toSpec, hqne, ht0]
    · rename_i ht
      have htne : total_workers.val ≠ 0 := by scalar_tac
      simp [WP.spec_ok, toSpec, hqne, htne]

/-- `DeliveryPoolDecision::should_retire` refines `shouldRetirePoolWorker`. -/
theorem should_retire_spec
    (queue_len total_workers min_idle_workers : Std.Usize) (timed_out : Bool) :
    delivery_pool_decision.DeliveryPoolDecision.should_retire
      queue_len total_workers min_idle_workers timed_out
      ⦃ r => r = shouldRetirePoolWorker queue_len.val total_workers.val min_idle_workers.val timed_out ⦄ := by
  unfold delivery_pool_decision.DeliveryPoolDecision.should_retire shouldRetirePoolWorker
  split
  · rename_i hq
    have hq0 : queue_len.val = 0 := by scalar_tac
    cases timed_out
    · simp [WP.spec_ok, hq0]
    · simp only [hq0, beq_self_eq_true, Bool.true_and]
      by_cases h : total_workers.val > min_idle_workers.val <;> simp [WP.spec_ok, h]
  · rename_i hq
    have hqne : queue_len.val ≠ 0 := by scalar_tac
    simp [WP.spec_ok, hqne]

/-- When spawn fails with a non-empty queue and zero live workers, `on_spawn_failure`
always selects `RunInline`, preventing #163 queue stalls. -/
theorem spawn_failure_never_strands_queued_job (queue_len total_workers : Std.Usize) :
    delivery_pool_decision.DeliveryPoolDecision.on_spawn_failure queue_len total_workers
      ⦃ r => NoStrandedQueueOnSpawnFailure queue_len.val total_workers.val (toSpec r) ⦄ := by
  apply WP.spec_mono (on_spawn_failure_spec queue_len total_workers)
  intro r hr hq ht
  rw [hr]
  unfold decidePoolSpawnFailure
  have hqne : queue_len.val ≠ 0 := by scalar_tac
  simp [hqne, ht]

/-- Whenever spawn-failure recovery stops returning `RunInline`, either the queue is empty
or at least one live worker exists to drain it. -/
theorem spawn_failure_stop_implies_empty_or_live_worker (queue_len total_workers : Std.Usize) :
    delivery_pool_decision.DeliveryPoolDecision.on_spawn_failure queue_len total_workers
      ⦃ r => StopImpliesEmptyOrLiveWorker queue_len.val total_workers.val (toSpec r) ⦄ := by
  apply WP.spec_mono (on_spawn_failure_spec queue_len total_workers)
  intro r hr hne
  rw [hr] at hne
  unfold decidePoolSpawnFailure at hne
  by_cases hq : queue_len.val = 0
  · exact Or.inl hq
  · by_cases ht : total_workers.val = 0
    · simp [hq, ht] at hne
    · exact Or.inr (Nat.pos_of_ne_zero ht)

/-- Retiring a worker never happens while any job is queued or at/below `min_idle_workers`. -/
theorem retire_never_leaves_non_empty_queue
    (queue_len total_workers min_idle_workers : Std.Usize) (timed_out : Bool) :
    delivery_pool_decision.DeliveryPoolDecision.should_retire
      queue_len total_workers min_idle_workers timed_out
      ⦃ r => r = true → queue_len.val = 0 ∧ timed_out = true ∧ total_workers.val > min_idle_workers.val ⦄ := by
  apply WP.spec_mono (should_retire_spec queue_len total_workers min_idle_workers timed_out)
  intro r hr htrue
  rw [hr] at htrue
  unfold shouldRetirePoolWorker at htrue
  simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq] at htrue
  exact ⟨htrue.1.1, htrue.1.2, htrue.2⟩

end DeliveryPoolDecision.Proofs
