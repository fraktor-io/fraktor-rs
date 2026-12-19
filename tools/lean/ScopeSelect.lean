-- SPDX-License-Identifier: Apache-2.0
import ScopeSelect.Funs

open Aeneas Aeneas.Std Result
namespace selection_scope_domain

/- The `visit` actions of `tools/xtask/specs/scope_select.qnt` establish `safe`: the
   verdict is `docs-only` exactly when the change has paths and every path is
   documentation. Each theorem computes the extracted Rust function for one branch. -/

/-- A change with paths whose every path is documentation is documentation-only. -/
theorem verdict_docs_only :
    verdict ⟨true, true⟩ = ok { docs_only := true } := rfl

/-- A change with a non-documentation path keeps the regular selection. -/
theorem verdict_regular :
    verdict ⟨true, false⟩ = ok { docs_only := false } := rfl

/-- An empty change keeps the regular selection whatever the documentation flag says. -/
theorem verdict_empty (docs : Bool) :
    verdict ⟨false, docs⟩ = ok { docs_only := false } := by
  cases docs <;> rfl

end selection_scope_domain
