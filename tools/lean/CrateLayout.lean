-- SPDX-License-Identifier: Apache-2.0
import CrateLayout.Funs

open Aeneas Aeneas.Std Result
namespace xtask_domain

open crate_layout

theorem member_valid_iff (validName matchesDir : Bool) :
    member_verdict validName matchesDir = ok MemberVerdict.Valid ↔
      (validName = true ∧ matchesDir = true) := by
  cases validName <;> cases matchesDir <;> simp [member_verdict]

theorem stray_path_rejected (hasReplacement : Bool) :
    tracked_path_verdict false hasReplacement ≠ ok TrackedPathVerdict.InWorkspaceMember := by
  cases hasReplacement <;> simp [tracked_path_verdict]

theorem stray_path_names_replacement :
    tracked_path_verdict false true = ok TrackedPathVerdict.StrayWithReplacement := rfl

theorem ref_verdict_accepts_iff (hasRef listed countMatches : Bool) :
    (ref_verdict hasRef listed countMatches = ok RefVerdict.Clean ∨
     ref_verdict hasRef listed countMatches = ok RefVerdict.Allowed) ↔
      (hasRef = listed ∧ ¬(hasRef = true ∧ listed = true ∧ countMatches = false)) := by
  cases hasRef <;> cases listed <;> cases countMatches <;> simp [ref_verdict]

theorem unlisted_ref_rejected (countMatches : Bool) :
    ref_verdict true false countMatches = ok RefVerdict.UnlistedReference := by
  cases countMatches <;> rfl

theorem stale_allowlist_rejected (countMatches : Bool) :
    ref_verdict false true countMatches = ok RefVerdict.StaleAllowlistEntry := by
  cases countMatches <;> rfl

theorem count_mismatch_rejected :
    ref_verdict true true false = ok RefVerdict.CountMismatch := rfl

theorem guard_passes_iff_all_hold (m s u a c : Bool) :
    guard_verdict m s u a c = ok GuardVerdict.Pass ↔
      (m = true ∧ s = true ∧ u = true ∧ a = true ∧ c = true) := by
  cases m <;> cases s <;> cases u <;> cases a <;> cases c <;> simp [guard_verdict]

end xtask_domain
