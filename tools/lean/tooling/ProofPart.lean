-- SPDX-License-Identifier: Apache-2.0
import ProofPart.Funs

/-! Proofs for `tools/xtask/check-domain/src/proof_part.rs` (#3212). The statements are the four
conditions and the violation codes 21 to 29 of `docs/design/mbt-definition-and-gate.md`, Sections
4.3 and 5, for every registration, every file and every number of declarations and replays. -/

open Aeneas Aeneas.Std Result
namespace check_domain.proof_part

/-- A string with at least one character. -/
def Named (p : ParentPath) : Prop := p.text = true ∧ p.empty = false

/-- A normalized repository-relative `.qnt` path. -/
def Normalized (p : ParentPath) : Prop :=
  p.absolute = false ∧ p.climbs = false ∧ p.canonical = true ∧ p.qnt = true

/-- A file of the repository. -/
def Exists (p : ParentPath) : Prop := p.file = true ∧ p.in_repository = true

/-- Condition 1 without the step limits: the path of another existing `.qnt` file. -/
def NamesParent (p : ParentPath) : Prop :=
  Named p ∧ Normalized p ∧ Exists p ∧ p.own_spec = false

/-- What each verdict says about the path: the first property that it lacks, or that it has all. -/
def Says (p : ParentPath) : ParentVerdict → Prop
  | .NotText => ¬ Named p
  | .NotNormalized => Named p ∧ ¬ Normalized p
  | .Missing => Named p ∧ Normalized p ∧ ¬ Exists p
  | .SelfReference => Named p ∧ Normalized p ∧ Exists p ∧ p.own_spec = true
  | .Accepted => NamesParent p

/-- What two different verdicts say excludes each other. -/
theorem says_unique (p : ParentPath) (v w : ParentVerdict) (hv : Says p v) (hw : Says p w) :
    v = w := by
  cases v <;> cases w <;> simp_all [Says, NamesParent]

/-- `judge_parent` ends for every path, with the verdict that is true of it. -/
theorem judge_parent_says (p : ParentPath) : judge_parent p ⦃ v => Says p v ⦄ := by
  unfold judge_parent
  repeat' split
  all_goals simp_all [Says, NamesParent, Named, Normalized, Exists]

/-- A verdict is given exactly when it is true of the path. -/
theorem judge_parent_spec (p : ParentPath) : judge_parent p ⦃ v => ∀ w, v = w ↔ Says p w ⦄ := by
  refine WP.spec_mono (judge_parent_says p) ?_
  intro v hv w
  exact ⟨ fun h => h ▸ hv, says_unique p v w hv ⟩

/-- Condition 3: only a valid positive `quint-connect` replay of the parent counts. -/
theorem replays_parent_spec (r : Replay) :
    replays_parent r ⦃ b => (b = true ↔
      r.of_parent = true ∧ r.positive = true ∧ r.quint_connect = true ∧ r.valid = true) ⦄ := by
  unfold replays_parent
  repeat' split
  all_goals simp_all

/-- Condition 4: an import brings state when it has some, is not the part, and is not among the
files of the parent. -/
theorem brings_state_spec (i : Import) :
    brings_state i ⦃ b => (b = true ↔
      i.has_state = true ∧ i.own_spec = false ∧ i.of_parent = false) ⦄ := by
  unfold brings_state
  repeat' split
  all_goals simp_all

/-- `max_steps` is the integer 1. -/
def OneStep (l : StepLimit) : Prop := ∃ n, l = .Integer n ∧ n.val = 1

theorem one_step_spec (l : StepLimit) (optional : Bool) :
    one_step l optional ⦃ b => (b = true ↔ OneStep l ∨ (l = .Absent ∧ optional = true)) ⦄ := by
  unfold one_step OneStep
  cases l with
  | Absent => simp
  | NotInteger => simp
  | Integer n =>
    simp only [WP.spec_ok, decide_eq_true_eq, reduceCtorEq, false_and, or_false,
      StepLimit.Integer.injEq, exists_eq_left']
    constructor
    · intro h; simp [h]
    · intro h; scalar_tac

/-- What the findings say about the part. A rule about the parent is judged only when there is
one. -/
structure Finds (p : ProofPart) (f : Findings) : Prop where
  parent : Says p.parent f.parent
  max_steps : f.max_steps = true ↔ ¬ OneStep p.max_steps
  full_max_steps : f.full_max_steps = true ↔
    ¬ (p.full_max_steps = .Absent ∨ OneStep p.full_max_steps)
  parent_not_imported : f.parent_not_imported = true ↔
    NamesParent p.parent ∧ p.imports_parent = false
  foreign_state : f.foreign_state = true ↔ NamesParent p.parent ∧ 0 < p.foreign_states.val
  own_state : f.own_state = true ↔ 0 < p.own_states.val
  own_run : f.own_run = true ↔ 0 < p.own_runs.val
  parent_not_registered : f.parent_not_registered = true ↔
    NamesParent p.parent ∧ p.parent_registrations.val = 0
  chained : f.chained = true ↔ NamesParent p.parent ∧ 0 < p.parent_parts.val
  parent_without_replay : f.parent_without_replay = true ↔
    NamesParent p.parent ∧ p.parent_replays.val = 0

theorem none_counted (n : Usize) : n = 0#usize ↔ n.val = 0 := by
  scalar_tac

/-- `judge` ends for every part and finds exactly the broken rules. -/
theorem judge_spec (p : ProofPart) : judge p ⦃ f => Finds p f ⦄ := by
  unfold judge
  step with judge_parent_spec p.parent as ⟨ v, hv ⟩
  have hsays := (hv v).mp rfl
  have haccepted : v = .Accepted ↔ NamesParent p.parent := hv .Accepted
  clear hv
  cases v
  case Accepted =>
    have hn : NamesParent p.parent := haccepted.mp rfl
    simp only [bind_ok, ↓reduceIte]
    step with one_step_spec p.max_steps false as ⟨ max, hmax ⟩
    step with one_step_spec p.full_max_steps true as ⟨ full, hfull ⟩
    simp only [Bool.false_eq_true, and_false, or_false] at hmax
    simp only [or_comm] at hfull
    constructor <;> simp [hsays, hn, ← hmax, ← hfull, none_counted]
  all_goals
    have hn : ¬ NamesParent p.parent := fun h => ParentVerdict.noConfusion (haccepted.mpr h)
    simp only [bind_ok, Bool.false_eq_true, ↓reduceIte]
    step with one_step_spec p.max_steps false as ⟨ max, hmax ⟩
    step with one_step_spec p.full_max_steps true as ⟨ full, hfull ⟩
    simp only [Bool.false_eq_true, and_false, or_false] at hmax
    simp only [or_comm] at hfull
    constructor <;> simp [hsays, hn, ← hmax, ← hfull]

/-- All four conditions of Section 4.3. -/
structure Keeps (p : ProofPart) : Prop where
  names_parent : NamesParent p.parent
  one_step : OneStep p.max_steps
  full_one_step : p.full_max_steps = .Absent ∨ OneStep p.full_max_steps
  imports_parent : p.imports_parent = true
  parent_registered : 1 ≤ p.parent_registrations.val
  parent_no_part : p.parent_parts.val = 0
  parent_replayed : 1 ≤ p.parent_replays.val
  no_state : p.own_states.val = 0
  no_run : p.own_runs.val = 0
  no_foreign_state : p.foreign_states.val = 0

/-- The findings that name no broken rule. -/
def Clean (f : Findings) : Prop :=
  f = ⟨ .Accepted, false, false, false, false, false, false, false, false, false ⟩

/-- One finding is enough to need a replay. -/
theorem exempt_spec (f : Findings) : exempt f ⦃ b => (b = true ↔ Clean f) ⦄ := by
  obtain ⟨ parent, a, b, c, d, e, g, h, i, j ⟩ := f
  unfold exempt Clean
  cases parent <;> simp only [bind_ok, ↓reduceIte, Bool.false_eq_true]
  all_goals repeat' split
  all_goals simp_all

/-- A part goes without a replay of its own exactly when it keeps all four conditions. -/
theorem exempt_judge_spec (p : ProofPart) :
    (do let f ← judge p; exempt f) ⦃ b => (b = true ↔ Keeps p) ⦄ := by
  step with judge_spec p as ⟨ f, hf ⟩
  refine WP.spec_mono (exempt_spec f) ?_
  intro b hb
  rw [hb]
  constructor
  · intro clean
    unfold Clean at clean
    subst clean
    obtain ⟨ h1, h2, h3, h4, h5, h6, h7, h8, h9, h10 ⟩ := hf
    have hnames : NamesParent p.parent := h1
    have no {q : Prop} (h : false = true ↔ q) : ¬ q := fun hq => Bool.noConfusion (h.mpr hq)
    have zero {n : Nat} (h : ¬ (NamesParent p.parent ∧ 0 < n)) : n = 0 :=
      Nat.eq_zero_of_not_pos fun hn => h ⟨ hnames, hn ⟩
    have pos {n : Nat} (h : ¬ (NamesParent p.parent ∧ n = 0)) : 1 ≤ n :=
      Nat.pos_of_ne_zero fun hn => h ⟨ hnames, hn ⟩
    exact {
      names_parent := hnames
      one_step := Classical.not_not.mp (no h2)
      full_one_step := Classical.not_not.mp (no h3)
      imports_parent := Bool.not_eq_false _ |>.mp fun hi => no h4 ⟨ hnames, hi ⟩
      no_foreign_state := zero (no h5)
      no_state := Nat.eq_zero_of_not_pos (no h6)
      no_run := Nat.eq_zero_of_not_pos (no h7)
      parent_registered := pos (no h8)
      parent_no_part := zero (no h9)
      parent_replayed := pos (no h10) }
  · intro keeps
    obtain ⟨ k1, k2, k3, k4, k5, k6, k7, k8, k9, k10 ⟩ := keeps
    obtain ⟨ h1, h2, h3, h4, h5, h6, h7, h8, h9, h10 ⟩ := hf
    have hparent := says_unique p.parent f.parent .Accepted h1 k1
    have no {b : Bool} {q : Prop} (h : b = true ↔ q) (hq : ¬ q) : b = false := by
      cases b
      · rfl
      · exact absurd (h.mp rfl) hq
    have r2 := no h2 (fun h => h k2)
    have r3 := no h3 (fun h => h k3)
    have r4 := no h4 (fun h => by simp [k4] at h)
    have r5 := no h5 (fun h => Nat.ne_of_gt h.2 k10)
    have r6 := no h6 (fun h => Nat.ne_of_gt h k8)
    have r7 := no h7 (fun h => Nat.ne_of_gt h k9)
    have r8 := no h8 (fun h => Nat.ne_of_gt k5 h.2)
    have r9 := no h9 (fun h => Nat.ne_of_gt h.2 k6)
    have r10 := no h10 (fun h => Nat.ne_of_gt k7 h.2)
    obtain ⟨ fparent, a, b, c, d, e, g, h, i, j ⟩ := f
    simp only at hparent r2 r3 r4 r5 r6 r7 r8 r9 r10
    subst hparent r2 r3 r4 r5 r6 r7 r8 r9 r10
    rfl

end check_domain.proof_part
