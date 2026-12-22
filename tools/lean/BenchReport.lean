-- SPDX-License-Identifier: Apache-2.0
import BenchReport.Funs

/-! Proofs for `tools/xtask/check-domain/src/bench_report.rs` (#2253). `judge_spec` translates
`caseVerdicts` and `report_spec` translates `completeOnly` of `tools/xtask/specs/bench_report.qnt`,
for any number of expected cases. -/

open Aeneas Aeneas.Std Result
namespace check_domain.bench_report

/-- `fillsCell` of the Quint model: a measured case whose median lies inside its interval, with a
positive time and a non-empty batch. -/
def FillsCell : Reading → Prop
  | .Measured batch lower median upper =>
    batch ≠ 0#u64 ∧ lower ≠ 0#u64 ∧ lower ≤ median ∧ median ≤ upper
  | _ => False

/-- A case is usable exactly when it can fill its cell. -/
theorem judge_spec (r : Reading) : judge r ⦃ v => (v = .Usable ↔ FillsCell r) ⦄ := by
  unfold judge
  cases r with
  | Missing => simp [FillsCell]
  | Malformed => simp [FillsCell]
  | Measured batch lower median upper =>
    simp only [FillsCell]
    repeat' split
    all_goals simp only [WP.spec_ok, reduceCtorEq, false_iff, true_iff]
    all_goals scalar_tac

theorem all_usable_loop_spec (rs : Slice Reading) :
    ∀ (n : Nat) (i : Usize), rs.length - i.val = n → i.val ≤ rs.length →
      all_usable_loop rs i ⦃ b =>
        (b = true ↔ ∀ k, i.val ≤ k → ∀ r, rs.val[k]? = some r → FillsCell r) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn hi
    rw [all_usable_loop]
    have hnot : ¬ (i < Slice.len rs) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, true_iff]
    intro k hk r hr
    rw [List.getElem?_eq_none (by scalar_tac)] at hr
    cases hr
  | succ n ih =>
    intro i hn hi
    rw [all_usable_loop]
    have hlt : i < Slice.len rs := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ r, hr ⟩
    have hget : rs.val[i.val]? = some r := by
      rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hr]
    step with judge_spec r as ⟨ v, hv ⟩
    cases v
    case Usable =>
      step as ⟨ i1, hi1 ⟩
      have next := ih i1 (by scalar_tac) (by scalar_tac)
      refine WP.spec_mono next ?_
      intro b hb
      rw [hb]
      constructor
      · intro h k hk r' hr'
        rcases Nat.eq_or_lt_of_le hk with heq | hgt
        · subst heq
          rw [hget] at hr'
          cases hr'
          exact hv.mp rfl
        · exact h k (by scalar_tac) r' hr'
      · intro h k hk r' hr'
        exact h k (by scalar_tac) r' hr'
    all_goals
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      intro h
      have := hv.mpr (h i.val (Nat.le_refl _) r hget)
      cases this

/-- `all_usable` holds exactly when every reading can fill its cell. -/
theorem all_usable_spec (rs : Slice Reading) :
    all_usable rs ⦃ b => (b = true ↔ ∀ r ∈ rs.val, FillsCell r) ⦄ := by
  unfold all_usable
  refine WP.spec_mono (all_usable_loop_spec rs _ 0#usize rfl (by scalar_tac)) ?_
  intro b hb
  rw [hb]
  constructor
  · intro h r hr
    obtain ⟨ k, hk ⟩ := List.mem_iff_getElem?.mp hr
    exact h k (by simp) r hk
  · intro h k _ r hr
    exact h r (List.mem_of_getElem? hr)

/-- A table is shown exactly when the command succeeded, no unknown case was measured, and every
expected case, of which there is at least one, can fill its cell. -/
theorem report_spec (succeeded unexpected : Bool) (rs : Slice Reading) :
    report succeeded unexpected rs ⦃ v =>
      (v = .Table ↔
        succeeded = true ∧ unexpected = false ∧ rs.length ≠ 0 ∧ ∀ r ∈ rs.val, FillsCell r) ⦄ := by
  unfold report
  cases succeeded with
  | false => simp
  | true =>
    cases unexpected with
    | true => simp
    | false =>
      simp only [↓reduceIte, Bool.false_eq_true]
      step as ⟨ empty, hempty ⟩
      cases empty with
      | true =>
        simp only [↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff]
        intro h
        exact h.1 (by simpa using hempty)
      | false =>
        simp only [↓reduceIte, Bool.false_eq_true]
        have hne : rs.length ≠ 0 := by simpa using hempty
        step with all_usable_spec rs as ⟨ usable, husable ⟩
        cases usable with
        | true =>
          simp only [↓reduceIte, WP.spec_ok, true_iff]
          exact ⟨ hne, husable.mp rfl ⟩
        | false =>
          simp only [↓reduceIte, Bool.false_eq_true, WP.spec_ok, reduceCtorEq, false_iff]
          intro h
          exact absurd (husable.mpr h.2) (by simp)

/-- A failed command is reported as such whatever it wrote. -/
theorem report_failed (unexpected : Bool) (rs : Slice Reading) :
    report false unexpected rs = ok .RunFailed := by
  simp [report]

/-- An unknown case is reported before the state of the expected ones. -/
theorem report_unexpected (rs : Slice Reading) : report true true rs = ok .UnexpectedCase := by
  simp [report]

end check_domain.bench_report
