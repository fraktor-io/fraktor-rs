-- SPDX-License-Identifier: Apache-2.0
import VeilRegistration.Funs

open Aeneas Aeneas.Std Result
namespace veil_domain

theorem invalid_name (proof invariants in_dir tracked reserved : Bool) :
    verdict ⟨false, proof, invariants, in_dir, tracked, reserved⟩ = ok Verdict.InvalidName := rfl

theorem model_check (in_dir tracked reserved : Bool) :
    verdict ⟨true, false, false, in_dir, tracked, reserved⟩ = ok Verdict.ModelCheck := rfl

theorem invariants_need_a_proof (in_dir tracked reserved : Bool) :
    verdict ⟨true, false, true, in_dir, tracked, reserved⟩ = ok Verdict.InvariantsWithoutProof := rfl

theorem proof_needs_invariants (in_dir tracked reserved : Bool) :
    verdict ⟨true, true, false, in_dir, tracked, reserved⟩ = ok Verdict.ProofWithoutInvariants := rfl

theorem proof_outside_dir (tracked reserved : Bool) :
    verdict ⟨true, true, true, false, tracked, reserved⟩ = ok Verdict.OutsideDir := rfl

theorem missing_proof (reserved : Bool) :
    verdict ⟨true, true, true, true, false, reserved⟩ = ok Verdict.MissingProof := rfl

theorem reserved_invariant :
    verdict ⟨true, true, true, true, true, true⟩ = ok Verdict.ReservedInvariant := rfl

/-- Veil checks the kernel proofs of an entry exactly when every value it gives Quint is a name and
it names a tracked proof file directly under tools/lean-veil/ and invariants, none of them named
`invariant`. -/
theorem prove_iff (e : Entry) :
    verdict e = ok Verdict.Prove ↔
      e.names = true ∧ e.proof = true ∧ e.invariants = true ∧ e.in_dir = true ∧ e.tracked = true ∧
        e.reserved = false := by
  obtain ⟨names, proof, invariants, in_dir, tracked, reserved⟩ := e
  cases names <;> cases proof <;> cases invariants <;> cases in_dir <;> cases tracked <;> cases reserved <;>
    simp [verdict]

/-- An entry with a value that is not a name is never checked. -/
theorem unnamed_never_checked (e : Entry) (h : e.names = false) :
    verdict e ≠ ok Verdict.Prove ∧ verdict e ≠ ok Verdict.ModelCheck := by
  obtain ⟨names, proof, invariants, in_dir, tracked, reserved⟩ := e
  simp only at h
  subst h
  simp [verdict]

/-- The verdict never fails. -/
theorem total (e : Entry) : ∃ v, verdict e = ok v := by
  obtain ⟨names, proof, invariants, in_dir, tracked, reserved⟩ := e
  cases names <;> cases proof <;> cases invariants <;> cases in_dir <;> cases tracked <;> cases reserved <;>
    exact ⟨_, rfl⟩

/-- `-` (45) neither begins nor continues a name, so no name reads as a command-line option. -/
theorem dash_never_starts : name_start 45#u8 = ok false := by
  first | rfl | decide | simp [name_start]

theorem dash_never_continues : name_continue 45#u8 = ok false := by
  first | rfl | decide | simp [name_continue, name_start]

theorem name_never_starts_with_dash (b : U8) (h : name_start b = ok true) : b ≠ 45#u8 := by
  intro hb
  subst hb
  rw [dash_never_starts] at h
  simp at h

/-- `_` (95) and the letters at both ends of each range begin a name; a digit (`0`, 48) only
follows. -/
theorem underscore_and_letters_start :
    name_start 95#u8 = ok true ∧ name_start 97#u8 = ok true ∧ name_start 122#u8 = ok true ∧
      name_start 65#u8 = ok true ∧ name_start 90#u8 = ok true := by
  first | exact ⟨rfl, rfl, rfl, rfl, rfl⟩ | decide | simp [name_start]

theorem digit_only_continues : name_start 48#u8 = ok false ∧ name_continue 48#u8 = ok true := by
  first | exact ⟨rfl, rfl⟩ | decide | simp [name_continue, name_start]

/-- The hourly Veil run starts exactly on a schedule or a dispatch of `main` itself. -/
theorem hourly_iff (r : Run) :
    hourly r = ok true ↔ r.main = true ∧ (r.trigger = Trigger.Schedule ∨ r.trigger = Trigger.Dispatch) := by
  obtain ⟨main, trigger⟩ := r
  cases main <;> cases trigger <;> simp [hourly]

/-- Another ref, a case variant of `refs/heads/main` among them, never starts it. -/
theorem not_main_never_hourly (t : Trigger) : hourly ⟨false, t⟩ = ok false := by
  cases t <;> rfl

/-- Another event never starts it, even on `main`. -/
theorem other_event_never_hourly (main : Bool) : hourly ⟨main, Trigger.Other⟩ = ok false := by
  cases main <;> rfl

end veil_domain
