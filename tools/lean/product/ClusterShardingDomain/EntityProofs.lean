/- The table of the states of an entity, for every pair of states (`Shard.scala:198-287`). -/
import ClusterShardingDomain.Basics

namespace ClusterShardingDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_cluster_sharding_kernel_domain ClusterShardingDomain.Spec
open entity.entity_state entity.ack_targets

variable {A : Type} {inst : core.cmp.PartialEq A A}

theorem allows_refines (s next : EntityState A) (remember : Bool) :
    EntityState.allows inst s next remember = ok (decide (kind next ∈ successors remember (kind s))) := by
  cases s <;> cases next <;> cases remember <;> rfl

/-- A transition that the table does not name keeps the state and names the request (`Shard.scala:179-191`). -/
theorem transition_refuses (s next : EntityState A) (remember : Bool)
    (h : kind next ∉ successors remember (kind s)) :
    EntityState.transition inst s next remember = ok (.Err ⟨s, next, remember⟩) := by
  cases s <;> cases next <;> cases remember <;>
    first
      | (exfalso; revert h; simp [kind, successors]; done)
      | simp [EntityState.transition, EntityState.allows]

/-- A transition that the table names reaches the requested state (`Shard.scala:198-281`). -/
theorem transition_accepts (s next : EntityState A) (remember : Bool)
    (h : kind next ∈ successors remember (kind s))
    (hs : ¬ (kind s = .rememberingStart ∧ kind next = .rememberingStart)) :
    EntityState.transition inst s next remember = ok (.Ok next) := by
  cases s <;> cases next <;> cases remember <;>
    first
      | (exfalso; revert h; simp [kind, successors]; done)
      | (exfalso; revert hs; simp [kind]; done)
      | simp [EntityState.transition, EntityState.allows]

variable [DecidableEq A]

theorem union_loop_refines (hEq : LawfulEq inst) (iter : alloc.vec.into_iter.IntoIter A) (self : AckTargets A)
    (hcap : self.targets.val.length + (rest iter).length ≤ Usize.max) :
    ∃ r, AckTargets.union_loop inst iter self = ok r ∧
      (∀ x, x ∈ r.targets.val ↔ x ∈ self.targets.val ∨ x ∈ rest iter) ∧
      (self.targets.val.Nodup → r.targets.val.Nodup) := by
  rw [AckTargets.union_loop]
  rcases hl : rest iter with _ | ⟨a, l⟩
  · rw [next_nil iter hl]
    exact ⟨self, by simp, by simp, id⟩
  · obtain ⟨it, hn, hit⟩ := next_cons iter a l hl
    have hlen : (rest iter).length = l.length + 1 := by simp [hl]
    by_cases hm : a ∈ self.targets.val
    · obtain ⟨r, hr, hx, hd⟩ := union_loop_refines hEq it self (by rw [hit]; scalar_tac)
      refine ⟨r, by simp [hn, contains_eq hEq, deref_val, hm, hr], fun x => ?_, hd⟩
      rw [hx, hit]
      constructor
      · rintro (h | h) <;> simp [h]
      · rintro (h | h)
        · exact Or.inl h
        · rcases List.mem_cons.mp h with rfl | h
          · exact Or.inl hm
          · exact Or.inr h
    · obtain ⟨w, hw, hwv⟩ := push_ok self.targets a (by scalar_tac)
      obtain ⟨r, hr, hx, hd⟩ := union_loop_refines hEq it ⟨w⟩ (by simp [hwv, hit]; scalar_tac)
      refine ⟨r, by simp [hn, contains_eq hEq, deref_val, hm, hw, hr], fun x => ?_, fun h => hd ?_⟩
      · rw [hx, hit]; simp [hwv, or_assoc]
      · simp only [hwv]
        exact List.nodup_append.mpr ⟨h, by simp, by rintro x hx y hy rfl; simp at hy; exact hm (hy ▸ hx)⟩
termination_by (rest iter).length
decreasing_by all_goals (rw [hit]; scalar_tac)

/-- Two starts of one entity merge, and nobody who waits for an ack is lost (`Shard.scala:238-245`). -/
theorem transition_merges_starts (hEq : LawfulEq inst) (waiting asking : AckTargets A) (remember : Bool)
    (hcap : waiting.targets.val.length + asking.targets.val.length ≤ Usize.max) :
    ∃ m, EntityState.transition inst (.RememberingStart waiting) (.RememberingStart asking) remember =
        ok (.Ok (.RememberingStart m)) ∧
      (∀ x, x ∈ m.targets.val ↔ x ∈ waiting.targets.val ∨ x ∈ asking.targets.val) ∧
      (waiting.targets.val.Nodup → m.targets.val.Nodup) := by
  obtain ⟨it, hit, hv⟩ := into_iter_ok asking.targets
  obtain ⟨m, hm, hx, hd⟩ := union_loop_refines hEq it waiting (by rw [hv]; exact hcap)
  exact ⟨m, by simp [EntityState.transition, AckTargets.union, hit, hm], by rwa [hv] at hx, hd⟩

end ClusterShardingDomain.Proofs
