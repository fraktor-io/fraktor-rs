-- SPDX-License-Identifier: Apache-2.0
import QuintPrSpecs.Funs

open Aeneas Aeneas.Std Result
namespace quint_pr_specs_domain

/-- A file outside `crates/*/specs/*.qnt` is never checked, whether present or deleted. -/
theorem outside_never_checked (present : Bool) :
    verdict ⟨false, present⟩ = ok Verdict.Outside := rfl

/-- A deleted spec is never checked. -/
theorem deleted_not_checked : verdict ⟨true, false⟩ = ok Verdict.Deleted := rfl

/-- An added or modified spec is checked. -/
theorem present_spec_checked : verdict ⟨true, true⟩ = ok Verdict.Check := rfl

/-- The pull request checks exactly the specs of the glob it leaves in place. -/
theorem checked_iff (spec present : Bool) :
    verdict ⟨spec, present⟩ = ok Verdict.Check ↔ spec = true ∧ present = true := by
  cases spec <;> cases present <;> simp [verdict]

end quint_pr_specs_domain
