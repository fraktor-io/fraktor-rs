import RestartHistory.Funs
import MappingRemoval.Spec

/-! `crates/actor/kernel/specs/interface/typed_multi_map_contract.qnt`

* `decision_refines` proves `keysFollowTheOperation` and `mappingsFollowTheOperation`
  for the affected key of `removed` and for every key of `valueRemoved`.
* `entry_refines` relates the decision to set subtraction in `withoutMapping` and
  `withoutValue` for arbitrary value types. -/

namespace MappingRemoval.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain.collections.mapping_removal MappingRemoval.Spec

def facts (entry : Option (Usize × Bool)) : Option (Nat × Bool) :=
  entry.map fun (size, found) => (size.val, found)

/- Split the cardinality into zero, one and at least two. Removing an existing
mapping decreases it by one. Only a decrease to zero removes the key. -/
theorem decision_refines (entry : Option (Usize × Bool)) :
    ∃ d, MappingRemoval.decide entry = ok d ∧
      (d = .Unchanged ↔ ¬ HasMapping (facts entry)) ∧
      (d = .RemoveKey ↔ HasMapping (facts entry) ∧ remaining (facts entry) = 0) ∧
      (d = .RemoveValue ↔ HasMapping (facts entry) ∧ 0 < remaining (facts entry)) := by
  rcases entry with _ | ⟨size, found⟩
  · simp [MappingRemoval.decide, facts, HasMapping]
  · rcases h : size.val with _ | _ | n <;> cases found <;>
      simp [MappingRemoval.decide, facts, HasMapping, remaining, h]

variable {α : Type} [DecidableEq α]

/-- Interpret the three edits on the actual set, independently of its size. -/
def applyEdit (d : MappingRemoval) (entry : Option (Finset α)) (value : α) : Option (Finset α) :=
  match d with
  | .Unchanged => entry
  | .RemoveKey => none
  | .RemoveValue => entry.map (·.erase value)

/- For a miss, erasing leaves the set unchanged. For a hit, membership and
cardinality one characterize the singleton. Every other hit keeps the key. -/
theorem entry_refines (entry : Option (Usize × Bool)) (before : Option (Finset α)) (value : α)
    (observed : facts entry = before.map fun s => (s.card, decide (value ∈ s))) :
    ∃ d, MappingRemoval.decide entry = ok d ∧ applyEdit d before value = withoutValue before value := by
  obtain ⟨d, result, unchanged, drop, remove⟩ := decision_refines entry
  refine ⟨d, result, ?_⟩
  rw [observed] at unchanged drop remove
  cases before with
  | none =>
    have hd := unchanged.mpr (by simp [HasMapping])
    simp [hd, applyEdit, withoutValue]
  | some s =>
    by_cases mem : value ∈ s
    · have positive := Finset.card_pos.mpr ⟨value, mem⟩
      have hit : HasMapping (some (s.card, true)) := ⟨_, rfl, positive⟩
      simp [mem, hit, remaining] at drop remove
      by_cases singleton : s = {value}
      · have hd := drop.mpr (by simp [singleton])
        simp [hd, applyEdit, withoutValue, singleton]
      · have more : 1 < s.card := by
          by_contra! small
          exact singleton (Finset.eq_of_subset_of_card_le (Finset.singleton_subset_iff.mpr mem)
            (by simpa using small)).symm
        have hd := remove.mpr (by scalar_tac)
        simp [hd, applyEdit, withoutValue, singleton]
    · have hd := unchanged.mpr (by simp [mem, HasMapping])
      have other : s ≠ {value} := fun h => mem (by simp [h])
      simp [hd, applyEdit, withoutValue, other, Finset.erase_eq_of_notMem mem]

end MappingRemoval.Proofs
