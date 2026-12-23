-- SPDX-License-Identifier: Apache-2.0
import Aeneas
import XtaskTestsPolicy.Funs

open Aeneas Aeneas.Std Result

namespace workflows_domain

/-- `xtask_test_run` names the first fact that holds, in the order named, root, elsewhere, and reports the
target unrun only when none holds (#1805). -/
theorem xtask_test_run_order (t : xtask_tests.XtaskTestTarget) :
    xtask_tests.xtask_test_run t = ok
      (if t.named then .Named
       else if t.root then .Root
       else if t.elsewhere then .Elsewhere
       else .Unrun) := by
  obtain ⟨r, n, e⟩ := t
  cases r <;> cases n <;> cases e <;> rfl

/-- A target reported unrun is one no required step runs: not by name, not as a root `[[test]]`, and not by
the reviewed command elsewhere (#1805). -/
theorem xtask_test_unrun (t : xtask_tests.XtaskTestTarget)
    (h : xtask_tests.xtask_test_run t = ok .Unrun) :
    t.named = false ∧ t.root = false ∧ t.elsewhere = false := by
  obtain ⟨r, n, e⟩ := t
  cases r <;> cases n <;> cases e <;> simp [xtask_tests.xtask_test_run] at h ⊢

/-- A manifest found by scanning `tools/xtask` counts exactly when no directory above it is named `tests` or
`target` (#1805). -/
theorem counts_manifest_iff (p : xtask_tests.ManifestPlace) :
    xtask_tests.counts_manifest p = ok (!p.in_tests && !p.in_target) := by
  obtain ⟨t, g⟩ := p
  cases t <;> cases g <;> rfl

end workflows_domain
