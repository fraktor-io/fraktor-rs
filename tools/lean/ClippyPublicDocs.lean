-- SPDX-License-Identifier: Apache-2.0
import ClippyPublicDocs.Funs

open Aeneas Aeneas.Std Result
namespace workflows_domain.clippy_docs

/- The `visit` action of `tools/xtask/specs/clippy_public_docs.qnt` establishes
   `safe` by splitting on package selection, library target, and harness.
   Each branch computes the advisory profile from the generated Rust function. -/

theorem preserve_strict (profile : DocAdvisory) (primary library harness : Bool)
    (excluded : primary = false ∨ library = false ∨ profile = .Strict) :
    doc_advisory profile primary library harness = ok .Strict := by
  rcases excluded with notPrimary | notLibrary | strictProfile
  · subst primary
    rfl
  · subst library
    cases primary <;> rfl
  · subst profile
    cases primary <;> cases library <;> rfl

theorem harness_safety_only (profile : DocAdvisory) (eligible : profile ≠ .Strict) :
    doc_advisory profile true true true = ok .Safety := by
  cases profile
  · exact (eligible rfl).elim
  all_goals rfl

theorem library_profile (profile : DocAdvisory) :
    doc_advisory profile true true false = ok profile := by
  cases profile <;> rfl

end workflows_domain.clippy_docs
