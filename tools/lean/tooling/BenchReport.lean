-- SPDX-License-Identifier: Apache-2.0
import BenchReport.Funs

/-! Proofs for `tools/xtask/check-domain/src/bench_report.rs` (#2253). `judge_spec` translates
`caseVerdicts` and `report_spec` translates `completeOnly` of `tools/xtask/specs/bench_report.qnt`,
for any number of expected cases. `judge_resource_spec` states when an entry of the memory and CPU
results can fill its row (#3174), from the definitions of the columns in the section "Statistics
Tables" of `benchmarks/actor-compare/README.md`. -/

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

/-- Every trial of the run is counted once, as OK or as KO, and there is one. The sum is the one of
the natural numbers, so counts whose sum leaves the machine's range never agree. -/
def CountsAgree (e : ResourceEntry) : Prop :=
  0 < e.total.val ∧ e.total.val = e.trials.val ∧ e.ok.val + e.ko.val = e.total.val

/-- Only an OK trial of a stream of messages has a rate. -/
def RateAgrees (e : ResourceEntry) : Prop :=
  e.has_rate = true ↔ e.rate_metric = true ∧ 0 < e.ok.val

/-- One sample already has Min, five percentiles, Max and Mean, no sample has none of the eight, and
the sample standard deviation divides by `N - 1`, so it needs two samples. -/
def FiguresAgree (e : ResourceEntry) : Prop :=
  (e.ok.val = 0 → e.figures.val = 0) ∧ (1 ≤ e.ok.val → e.figures.val = 8) ∧
    (e.has_deviation = true ↔ 2 ≤ e.ok.val)

/-- What each verdict says about the entry: the first of the five conditions that fails, or that
all of them hold. -/
def Says (e : ResourceEntry) : ResourceVerdict → Prop
  | .TrialCounts => ¬ CountsAgree e
  | .KoShare => CountsAgree e ∧ e.ko_share_agrees = false
  | .Rate => CountsAgree e ∧ e.ko_share_agrees = true ∧ ¬ RateAgrees e
  | .Unit => CountsAgree e ∧ e.ko_share_agrees = true ∧ RateAgrees e ∧ e.unit_agrees = false
  | .Figures =>
    CountsAgree e ∧ e.ko_share_agrees = true ∧ RateAgrees e ∧ e.unit_agrees = true ∧
      ¬ FiguresAgree e
  | .Usable =>
    CountsAgree e ∧ e.ko_share_agrees = true ∧ RateAgrees e ∧ e.unit_agrees = true ∧
      FiguresAgree e

/-- What two different verdicts say excludes each other. -/
theorem says_unique (e : ResourceEntry) (v w : ResourceVerdict) (hv : Says e v) (hw : Says e w) :
    v = w := by
  cases v <;> cases w <;> simp_all [Says]

/-- `judge_resource` ends for every entry, with the verdict that is true of it. -/
theorem judge_resource_says (e : ResourceEntry) : judge_resource e ⦃ v => Says e v ⦄ := by
  unfold judge_resource
  have hfigures : (if e.ok > 0#usize then ok FIGURES else ok 0#usize) =
      ok (if e.ok > 0#usize then 8#usize else 0#usize) := by
    simp only [FIGURES]; split <;> rfl
  have hmeasured : (if e.rate_metric = true then ok (decide (e.ok > 0#usize)) else ok false) =
      ok (e.rate_metric && decide (e.ok > 0#usize)) := by
    cases e.rate_metric <;> rfl
  simp only [hfigures, hmeasured, bind_ok, bne_iff_ne, ne_eq]
  generalize hexpected : (if e.ok > 0#usize then 8#usize else 0#usize) = expected
  split
  · simp only [WP.spec_ok, Says, CountsAgree]; scalar_tac
  split
  · simp only [WP.spec_ok, Says, CountsAgree]; scalar_tac
  split
  · simp only [WP.spec_ok, Says, CountsAgree]; scalar_tac
  step as ⟨ rest, hrest ⟩
  split
  · simp only [WP.spec_ok, Says, CountsAgree]; scalar_tac
  have hcounts : CountsAgree e := by unfold CountsAgree; scalar_tac
  split
  case isFalse hshare => simpa [WP.spec_ok, Says, hcounts] using hshare
  rename_i hshare
  have hrate : RateAgrees e ↔ e.has_rate = (e.rate_metric && decide (e.ok > 0#usize)) := by
    unfold RateAgrees
    cases e.has_rate <;> cases e.rate_metric <;> simp
  split
  case isTrue h => rw [WP.spec_ok]; exact ⟨ hcounts, hshare, fun agrees => h (hrate.mp agrees) ⟩
  rename_i h
  have hrate := hrate.mpr (Decidable.not_not.mp h)
  split
  case isFalse hunit => rw [WP.spec_ok]; exact ⟨ hcounts, hshare, hrate, by simpa using hunit ⟩
  rename_i hunit
  have hdeviation : (e.has_deviation = true ↔ 2 ≤ e.ok.val) ↔
      e.has_deviation = decide (e.ok > 1#usize) := by
    cases e.has_deviation <;> simp
    scalar_tac
  have hcount : ((e.ok.val = 0 → e.figures.val = 0) ∧ (1 ≤ e.ok.val → e.figures.val = 8)) ↔
      e.figures = expected := by
    subst hexpected; split <;> scalar_tac
  split
  case isTrue h =>
    rw [WP.spec_ok]; exact ⟨ hcounts, hshare, hrate, hunit, fun f => h (hcount.mp ⟨ f.1, f.2.1 ⟩) ⟩
  rename_i h
  have hcount := hcount.mpr (Decidable.not_not.mp h)
  split
  case isTrue h =>
    rw [WP.spec_ok]; exact ⟨ hcounts, hshare, hrate, hunit, fun f => h (hdeviation.mp f.2.2) ⟩
  rename_i h
  rw [WP.spec_ok]
  exact ⟨ hcounts, hshare, hrate, hunit, hcount.1, hcount.2,
    hdeviation.mpr (Decidable.not_not.mp h) ⟩

/-- A verdict is given exactly when it is true of the entry. An entry is usable exactly when its
counts, share of KO trials, rate, unit and figures all agree. -/
theorem judge_resource_spec (e : ResourceEntry) :
    judge_resource e ⦃ v => ∀ w, v = w ↔ Says e w ⦄ := by
  refine WP.spec_mono (judge_resource_says e) ?_
  intro v hv w
  exact ⟨ fun h => h ▸ hv, says_unique e v w hv ⟩

end check_domain.bench_report
