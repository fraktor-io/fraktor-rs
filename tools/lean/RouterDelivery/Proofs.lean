import HeavyQueueGuard
/-
Proofs about `ConsistentHashRing` and `TailChoppingSchedule`
(`crates/fraktor-actor-kernel-domain/src/routing/`, #1254) against `RouterDelivery.Spec`.
-/
import RestartHistory.Funs
import RouterDelivery.Spec

namespace RouterDelivery.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

/-! ## ConsistentHashRing proofs -/

theorem effective_virtual_nodes_factor_refines
    (self : routing.consistent_hash_ring.ConsistentHashRing) (configured : Std.U32) :
    routing.consistent_hash_ring.ConsistentHashRing.effective_virtual_nodes_factor self configured ⦃ r =>
      r.val = RouterDelivery.Spec.effectiveVirtualNodesFactor configured.val self.default_virtual_nodes_factor.val ⦄ := by
  unfold routing.consistent_hash_ring.ConsistentHashRing.effective_virtual_nodes_factor
  unfold RouterDelivery.Spec.effectiveVirtualNodesFactor
  split
  · rename_i h0
    simp only [WP.spec_ok]
    have hc : configured.val = 0 := by scalar_tac
    simp [hc]
  · rename_i hne
    simp only [WP.spec_ok]
    have hc : configured.val ≠ 0 := by scalar_tac
    simp [hc]

theorem effective_virtual_nodes_factor_positive
    (self : routing.consistent_hash_ring.ConsistentHashRing) (configured : Std.U32)
    (hdef : 1 ≤ self.default_virtual_nodes_factor.val) :
    routing.consistent_hash_ring.ConsistentHashRing.effective_virtual_nodes_factor self configured ⦃ r =>
      1 ≤ r.val ⦄ := by
  apply WP.spec_mono (effective_virtual_nodes_factor_refines self configured)
  intro r hr
  rw [hr]
  unfold RouterDelivery.Spec.effectiveVirtualNodesFactor
  split_ifs <;> scalar_tac

theorem is_valid_virtual_nodes_factor_refines (v : Std.U32) :
    routing.consistent_hash_ring.ConsistentHashRing.is_valid_virtual_nodes_factor v ⦃ r =>
      r = decide (1 ≤ v.val) ⦄ := by
  unfold routing.consistent_hash_ring.ConsistentHashRing.is_valid_virtual_nodes_factor
  simp only [WP.spec_ok]
  rw [decide_eq_decide]
  constructor <;> intro h <;> scalar_tac

theorem clockwise_index_empty (search_pos : Std.Usize) :
    routing.consistent_hash_ring.ConsistentHashRing.clockwise_index 0#usize search_pos ⦃ r =>
      r = none ⦄ := by
  unfold routing.consistent_hash_ring.ConsistentHashRing.clockwise_index
  simp [WP.spec_ok]

theorem clockwise_index_in_bounds (ring_len search_pos : Std.Usize) (hpos : 0 < ring_len.val) :
    routing.consistent_hash_ring.ConsistentHashRing.clockwise_index ring_len search_pos ⦃ r =>
      ∃ idx, r = some idx ∧ idx.val < ring_len.val ⦄ := by
  unfold routing.consistent_hash_ring.ConsistentHashRing.clockwise_index
  split
  · exfalso; scalar_tac
  · split
    · simp only [WP.spec_ok]
      exact ⟨search_pos, rfl, by scalar_tac⟩
    · simp only [WP.spec_ok]
      exact ⟨0#usize, rfl, by scalar_tac⟩

theorem clockwise_index_wraps_to_zero (ring_len search_pos : Std.Usize)
    (hpos : 0 < ring_len.val) (hge : ring_len.val ≤ search_pos.val) :
    routing.consistent_hash_ring.ConsistentHashRing.clockwise_index ring_len search_pos ⦃ r =>
      r = some 0#usize ⦄ := by
  unfold routing.consistent_hash_ring.ConsistentHashRing.clockwise_index
  split
  · exfalso; scalar_tac
  · split
    · exfalso; scalar_tac
    · simp [WP.spec_ok]

/-! ## TailChoppingSchedule proofs -/

theorem next_candidate_after_complete
    (self : routing.tail_chopping_schedule.TailChoppingSchedule)
    (hdone : self.completed = true) :
    routing.tail_chopping_schedule.TailChoppingSchedule.next_candidate self ⦃ r =>
      r = (routing.tail_chopping_step.TailChoppingStep.AlreadyCompleted, self) ⦄ := by
  unfold routing.tail_chopping_schedule.TailChoppingSchedule.next_candidate
  simp [hdone, WP.spec_ok]

theorem next_candidate_advances_in_bounds
    (self : routing.tail_chopping_schedule.TailChoppingSchedule)
    (hopen : self.completed = false)
    (hlt : self.next_index.val < self.routee_count.val) :
    routing.tail_chopping_schedule.TailChoppingSchedule.next_candidate self ⦃ r =>
      r.1 = routing.tail_chopping_step.TailChoppingStep.SendTo self.next_index ∧
      r.2.next_index.val = self.next_index.val + 1 ∧
      r.2.next_index.val ≤ r.2.routee_count.val ∧
      r.2.completed = false ⦄ := by
  unfold routing.tail_chopping_schedule.TailChoppingSchedule.next_candidate
  simp only [hopen, Bool.false_eq_true, ↓reduceIte]
  split
  · step as ⟨next_i, hnext⟩
    scalar_tac
  · exfalso; scalar_tac

theorem next_candidate_exhausted
    (self : routing.tail_chopping_schedule.TailChoppingSchedule)
    (hopen : self.completed = false)
    (hge : self.routee_count.val ≤ self.next_index.val) :
    routing.tail_chopping_schedule.TailChoppingSchedule.next_candidate self ⦃ r =>
      r = (routing.tail_chopping_step.TailChoppingStep.Exhausted, self) ⦄ := by
  unfold routing.tail_chopping_schedule.TailChoppingSchedule.next_candidate
  split
  · exfalso; simp_all
  · split
    · exfalso; scalar_tac
    · simp [WP.spec_ok]

theorem should_arm_next_interval_refines
    (self : routing.tail_chopping_schedule.TailChoppingSchedule) :
    routing.tail_chopping_schedule.TailChoppingSchedule.should_arm_next_interval self ⦃ r =>
      r = RouterDelivery.Spec.shouldArmNextInterval self.routee_count.val self.next_index.val self.completed ⦄ := by
  unfold routing.tail_chopping_schedule.TailChoppingSchedule.should_arm_next_interval
  unfold RouterDelivery.Spec.shouldArmNextInterval
  split
  · simp [WP.spec_ok]
  · simp only [WP.spec_ok]
    rw [decide_eq_decide]
    constructor <;> intro h <;> scalar_tac

theorem complete_single_winner
    (self : routing.tail_chopping_schedule.TailChoppingSchedule) :
    routing.tail_chopping_schedule.TailChoppingSchedule.complete self ⦃ r =>
      r.1 = !self.completed ∧ r.2.completed = true ⦄ := by
  unfold routing.tail_chopping_schedule.TailChoppingSchedule.complete
  split
  · rename_i hdone
    simp [hdone, WP.spec_ok]
  · rename_i hopen
    have hf : self.completed = false := by cases h : self.completed <;> simp_all
    simp [hf, WP.spec_ok]

end RouterDelivery.Proofs
