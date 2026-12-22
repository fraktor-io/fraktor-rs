-- SPDX-License-Identifier: Apache-2.0
import LeanLayout.Funs
import LeanLayout.Spec

/-! The decisions of `tools/xtask/check-domain/src/lean_layout.rs` meet `LeanLayout.Spec` (#2224).
Source: `placedIsUnambiguous`, `fileHasOneOwner` and `emptyRunFails` of
`tools/xtask/specs/lean_layout.qnt`. -/

namespace LeanLayout.Proofs
open Aeneas Aeneas.Std Result check_domain.lean_layout LeanLayout.Spec

private theorem forall_group (p : Group → Prop) : (∀ g, p g) ↔ p .Product ∧ p .Tooling ∧ p .Examples :=
  ⟨fun h => ⟨h _, h _, h _⟩, fun h g => by cases g <;> simp [h]⟩

/-- A target passes exactly when it belongs to a group and lives in the directory of that group. -/
theorem placed_iff (rust inside : Groups) (declared : Declared) (g : Group) :
    target_verdict rust declared inside = ok (.Placed g) ↔ belongsTo rust declared g ∧ has inside g = true := by
  obtain ⟨p, t, e⟩ := rust
  obtain ⟨ip, it, ie⟩ := inside
  cases p <;> cases t <;> cases e <;> cases declared <;> cases g <;> cases ip <;> cases it <;> cases ie <;>
    simp [target_verdict, placed, holds, belongsTo, isOnly, isEmpty, has, forall_group] <;>
    (rename_i h; cases h <;> simp)

/-- A target of a group is rejected for its directory exactly when it lives outside it. -/
theorem wrong_directory_iff (rust inside : Groups) (declared : Declared) (g : Group) :
    target_verdict rust declared inside = ok (.WrongDirectory g) ↔
      belongsTo rust declared g ∧ has inside g = false := by
  obtain ⟨p, t, e⟩ := rust
  obtain ⟨ip, it, ie⟩ := inside
  cases p <;> cases t <;> cases e <;> cases declared <;> cases g <;> cases ip <;> cases it <;> cases ie <;>
    simp [target_verdict, placed, holds, belongsTo, isOnly, isEmpty, has, forall_group] <;>
    (rename_i h; cases h <;> simp)

/-- Without Rust paths a target has to declare its group. -/
theorem missing_group_iff (rust inside : Groups) (declared : Declared) :
    target_verdict rust declared inside = ok .MissingGroup ↔ isEmpty rust ∧ declared = .Absent := by
  obtain ⟨p, t, e⟩ := rust
  obtain ⟨ip, it, ie⟩ := inside
  cases p <;> cases t <;> cases e <;> cases declared <;> cases ip <;> cases it <;> cases ie <;>
    simp [target_verdict, placed, holds, isEmpty, has, forall_group] <;>
    (rename_i h; cases h <;> simp)

/-- Rust paths of two groups are rejected, whatever the target declares and wherever it lives. -/
theorem two_groups_rejected (rust inside : Groups) (declared : Declared) (g h : Group) (different : g ≠ h)
    (first : has rust g = true) (second : has rust h = true) :
    target_verdict rust declared inside = ok .MixedGroups := by
  obtain ⟨p, t, e⟩ := rust
  cases g <;> cases h <;> simp_all [has, target_verdict]

/-- A file passes exactly when it is accounted for. -/
theorem file_passes_iff (owners : U32) (libraryRoot listed : Bool) :
    (file_verdict owners libraryRoot listed = ok .Owned ∨ file_verdict owners libraryRoot listed = ok .Shared) ↔
      accountedFor owners.val libraryRoot listed := by
  unfold file_verdict accountedFor
  split
  · next h => cases libraryRoot <;> cases listed <;> simp [h]
  · next h =>
    split
    · next one => simp [one]
    · next other =>
      have zero : owners.val ≠ 0 := by scalar_tac
      have notOne : owners.val ≠ 1 := by scalar_tac
      simp [zero, notOne]

/-- Two or more owners are always reported as such. -/
theorem several_owners_iff (owners : U32) (libraryRoot listed : Bool) :
    file_verdict owners libraryRoot listed = ok .SeveralOwners ↔ 1 < owners.val := by
  unfold file_verdict
  split
  · next h => cases libraryRoot <;> cases listed <;> simp [h]
  · next h =>
    split
    · next one => simp [one]
    · next other =>
      have : 1 < owners.val := by scalar_tac
      simp [this]

/-- A run passes only with at least one target and without a fault. -/
theorem passes_iff (targets faults : U32) :
    passes targets faults = ok true ↔ 0 < targets.val ∧ faults.val = 0 := by
  unfold passes
  split
  · next h =>
    have positive : 0 < targets.val := by scalar_tac
    simp only [ok.injEq, decide_eq_true_eq, positive, true_and]
    constructor
    · intro h; simp [h]
    · intro h; scalar_tac
  · next h =>
    have none : ¬ 0 < targets.val := by scalar_tac
    simp [none]

end LeanLayout.Proofs
