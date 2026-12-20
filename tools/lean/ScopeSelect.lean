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

/-- `merge_group` selects affected crates if and only if the diff is readable, non-empty,
    and every changed path maps to a workspace crate under `crates/` (#2070). -/
theorem merge_group_scope_selected_iff (diff : MergeGroupDiff) :
    merge_group_scope_decision diff = ok .Selected ↔
      diff.diff_readable = true ∧ diff.has_changes = true ∧ diff.all_crate_paths = true := by
  rcases diff with ⟨dr, hc, ac⟩
  cases dr <;> cases hc <;> cases ac <;> simp [merge_group_scope_decision]

/-- An unreadable diff fails closed to `FullWorkspace` (#2070). -/
theorem merge_group_scope_unreadable_fail_closed (hc ac : Bool) :
    merge_group_scope_decision ⟨false, hc, ac⟩ = ok .FullWorkspace := by
  cases hc <;> cases ac <;> rfl

/-- An empty diff fails closed to `FullWorkspace` (#2070). -/
theorem merge_group_scope_empty_fail_closed (dr ac : Bool) :
    merge_group_scope_decision ⟨dr, false, ac⟩ = ok .FullWorkspace := by
  cases dr <;> cases ac <;> rfl

/-- Any root/Cargo/workflow/tools/unknown path fails closed to `FullWorkspace` (#2070). -/
theorem merge_group_scope_global_trigger_fail_closed (dr hc : Bool) :
    merge_group_scope_decision ⟨dr, hc, false⟩ = ok .FullWorkspace := by
  cases dr <;> cases hc <;> rfl

/-- Reverse-dependency propagation is monotone: an already-selected crate stays selected (#2070). -/
theorem propagate_reverse_dep_monotone (dep : Bool) :
    propagate_reverse_dep true dep = ok true := by
  cases dep <;> rfl

/-- Reverse-dependency propagation is sound: if a dependency is selected, the dependent becomes selected (#2070). -/
theorem propagate_reverse_dep_sound (pkg : Bool) :
    propagate_reverse_dep pkg true = ok true := by
  cases pkg <;> rfl

/-- Applying `propagate_reverse_dep` restores the reverse-dependency closure invariant (#2070). -/
theorem propagate_reverse_dep_restores_closure (pkg dep s : Bool)
    (h : propagate_reverse_dep pkg dep = ok s) :
    is_reverse_dep_closed s dep = ok true := by
  cases pkg <;> cases dep <;> cases s <;>
    simp [propagate_reverse_dep, is_reverse_dep_closed] at h ⊢

/-- Exact characterization of reverse-dependency edge closure (#2070). -/
theorem is_reverse_dep_closed_iff (pkg dep : Bool) :
    is_reverse_dep_closed pkg dep = ok true ↔ (dep = true → pkg = true) := by
  cases pkg <;> cases dep <;> simp [is_reverse_dep_closed]

end selection_scope_domain
