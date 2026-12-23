-- SPDX-License-Identifier: Apache-2.0
import LightCheck.Funs

open Aeneas Aeneas.Std Result
namespace xtask_domain.light_check

/- The invariants of `tools/xtask/specs/light_check.qnt`, proved on the extracted Rust functions.
   `ciRuns` of the specification is `in_ci = true ∧ docs_only = false`. -/

/-- `nothingIsLost`, second part: a touched check that no CI job runs for this change runs here. -/
theorem place_runs_what_ci_does_not (light in_ci docs_only : Bool)
    (h : ¬(in_ci = true ∧ docs_only = false)) :
    place true light in_ci docs_only = ok .Run := by
  cases light <;> cases in_ci <;> cases docs_only <;> simp [place] at h ⊢

/-- `nothingIsLost`, first part: a check is left to CI only when a CI job runs it for this change.
    The other conditions say that the change touches the check and that the check is not light. -/
theorem place_leaves_to_ci_iff (touched light in_ci docs_only : Bool) :
    place touched light in_ci docs_only = ok .LeaveToCi ↔
      touched = true ∧ light = false ∧ in_ci = true ∧ docs_only = false := by
  cases touched <;> cases light <;> cases in_ci <;> cases docs_only <;> simp [place]

/-- `skipsAreListed`: only a check the change does not touch is neither run nor listed. -/
theorem place_unaffected_iff (touched light in_ci docs_only : Bool) :
    place touched light in_ci docs_only = ok .Unaffected ↔ touched = false := by
  cases touched <;> cases light <;> cases in_ci <;> cases docs_only <;> simp [place]

/-- `changedTestsAreSeen`, for a file of a test target: the target runs. -/
theorem reach_test_target (lib bins : Bool) : reach .TestTarget lib bins = ok .Target := rfl

/-- `changedTestsAreSeen`, for a shared test file: it is reported, not dropped. -/
theorem reach_test_support (lib bins : Bool) : reach .TestSupport lib bins = ok .Unresolved := rfl

/-- `changedTestsAreSeen`, for a source: it selects the unit tests the package has. -/
theorem reach_source (lib bins : Bool) (h : lib = true ∨ bins = true) :
    reach .Source lib bins = ok (.Unit lib bins) := by
  cases lib <;> cases bins <;> simp [reach] at h ⊢

/-- Nothing is selected only for a file outside the sources and tests, or for a source of a package
    without unit tests. -/
theorem reach_nothing_iff (role : FileRole) (lib bins : Bool) :
    reach role lib bins = ok .Nothing ↔
      role = .Other ∨ (role = .Source ∧ lib = false ∧ bins = false) := by
  cases role <;> cases lib <;> cases bins <;> simp [reach]

end xtask_domain.light_check
