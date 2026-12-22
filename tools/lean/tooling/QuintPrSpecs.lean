-- SPDX-License-Identifier: Apache-2.0
import QuintPrSpecs.Funs

open Aeneas Aeneas.Std Result
namespace quint_pr_specs_domain

/-- A file outside the target spec set is never checked. -/
theorem outside_never_checked
    (present touched comparable content reg tcCovered : Bool) :
    verdict ⟨false, present, touched, comparable, content, reg, tcCovered⟩ = ok Verdict.Outside := rfl

/-- A deleted target spec is never checked. -/
theorem deleted_not_checked
    (touched comparable content reg tcCovered : Bool) :
    verdict ⟨true, false, touched, comparable, content, reg, tcCovered⟩ = ok Verdict.Deleted := rfl

/-- Any present target spec that cannot be read or compared fails closed to a full check. -/
theorem uncomparable_always_full
    (touched content reg tcCovered : Bool) :
    verdict ⟨true, true, touched, false, content, reg, tcCovered⟩ = ok Verdict.Full := rfl

/-- Any present target spec whose content or transitive imports changed always gets a full check. -/
theorem content_changed_always_full
    (touched comparable reg tcCovered : Bool) :
    verdict ⟨true, true, touched, comparable, false, reg, tcCovered⟩ = ok Verdict.Full := by
  cases comparable <;> rfl

/-- Any present target spec whose registration changed (excluding path) always gets a full check. -/
theorem registration_changed_always_full
    (touched comparable content tcCovered : Bool) :
    verdict ⟨true, true, touched, comparable, content, false, tcCovered⟩ = ok Verdict.Full := by
  cases comparable <;> cases content <;> rfl

/-- A touched target spec that is not covered by `ci.yml`'s typecheck is never reduced. -/
theorem uncovered_touched_always_full
    (comparable content reg : Bool) :
    verdict ⟨true, true, true, comparable, content, reg, false⟩ = ok Verdict.Full := by
  cases comparable <;> cases content <;> cases reg <;> rfl

/-- A spec is reduced to typecheck-only if and only if it is a present, touched, comparable,
    typecheck-covered target spec whose content, transitive imports, and registration all match the base. -/
theorem typecheck_iff (c : SpecChange) :
    verdict c = ok Verdict.Typecheck ↔
      c.target_spec = true ∧ c.present = true ∧ c.comparable = true ∧
      c.content_matches_base = true ∧ c.registration_matches_base = true ∧
      c.touched = true ∧ c.typecheck_covered = true := by
  cases c with
  | mk target present touched comparable content reg tcCovered =>
    cases target <;> cases present <;> cases comparable <;> cases content <;> cases reg <;> cases touched <;> cases tcCovered <;> simp [verdict]

/-- Exact characterization of when a spec receives a full check. -/
theorem full_iff (c : SpecChange) :
    verdict c = ok Verdict.Full ↔
      c.target_spec = true ∧ c.present = true ∧
      (c.comparable = false ∨ c.content_matches_base = false ∨ c.registration_matches_base = false ∨
        (c.touched = true ∧ c.typecheck_covered = false)) := by
  cases c with
  | mk target present touched comparable content reg tcCovered =>
    cases target <;> cases present <;> cases comparable <;> cases content <;> cases reg <;> cases touched <;> cases tcCovered <;> simp [verdict]

end quint_pr_specs_domain
