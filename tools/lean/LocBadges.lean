-- SPDX-License-Identifier: Apache-2.0
import LocBadges.Funs

namespace LocBadges
open Aeneas Aeneas.Std Result loc_badges_domain

/-- Only a path that ends inside `crates/<package>/src` counts as product code. -/
theorem product_iff_source (s : Scope) : category s = ok Category.Product ↔ s = Scope.Source := by
  cases s <;> simp [category]

/-- Once a path is excluded, no later component can make it product code. -/
theorem excluded_scopes_absorb (s : Scope) (g : Segment)
    (h : s ≠ Scope.Root ∧ s ≠ Scope.Crates ∧ s ≠ Scope.Package ∧ s ≠ Scope.Source) :
    step s g = ok s := by
  cases s <;> cases g <;> simp_all [step]

theorem source_only_from_package_src (s : Scope) (g : Segment) (h : s ≠ Scope.Source) :
    step s g = ok Scope.Source → s = Scope.Package ∧ g = Segment.Src := by
  cases s <;> cases g <;> simp_all [step]

theorem package_only_from_non_testkit_crate (s : Scope) (g : Segment) :
    step s g = ok Scope.Package → s = Scope.Crates ∧ g ≠ Segment.Testkit := by
  cases s <;> cases g <;> simp [step]

theorem testkit_crate_is_excluded (g : Segment) :
    step Scope.Crates g = ok Scope.Testkit ↔ g = Segment.Testkit := by
  cases g <;> simp [step]

theorem test_modules_leave_source (g : Segment) :
    step Scope.Source g = ok Scope.Test ↔ g = Segment.Tests ∨ g = Segment.TestModule := by
  cases g <;> simp [step]

theorem other_components_stay_in_source (g : Segment) :
    step Scope.Source g = ok Scope.Source ↔ g ≠ Segment.Tests ∧ g ≠ Segment.TestModule := by
  cases g <;> simp [step]

theorem abbreviate_one (count : Std.U64) (h : count.val < 1000) :
    abbreviate count = ok { whole := count, tenth := 0#u64, scale := Scale.One } := by
  unfold abbreviate
  simp [show count < 1000#u64 by scalar_tac]

theorem abbreviate_thousand (count : Std.U64) (h1 : 1000 ≤ count.val) (h2 : count.val < 1000000) :
    abbreviate count ⦃ r => r.scale = Scale.Thousand ∧ r.whole.val = count.val / 1000 ∧ r.tenth.val = 0 ⦄ := by
  unfold abbreviate
  rw [ite_eq_right (show ¬ count < 1000#u64 by scalar_tac),
    ite_eq_left (show count < 1000000#u64 by scalar_tac)]
  step*

theorem abbreviate_million (count : Std.U64) (h : 1000000 ≤ count.val) :
    abbreviate count ⦃ r => r.scale = Scale.Million ∧ r.whole.val = count.val / 100000 / 10 ∧
      r.tenth.val = count.val / 100000 % 10 ⦄ := by
  unfold abbreviate
  rw [ite_eq_right (show ¬ count < 1000#u64 by scalar_tac),
    ite_eq_right (show ¬ count < 1000000#u64 by scalar_tac)]
  step*

end LocBadges
