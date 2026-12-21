-- SPDX-License-Identifier: Apache-2.0
import IssueLabeler.Funs
import IssueLabeler.Spec

/-! Proofs for `issue-labeler-domain` (#748):
    1. Pure classifier & reconcile decisions extracted from `classify.rs` and `reconcile.rs`:
       - Explicit issue-type precedence (`api_type` and existing `bug`/`enhancement` labels
         over title/body cues; conflicting explicit evidence or ambiguous cues -> `none`).
       - Rule-allowlist admission & explicit-type bypass (`should_emit_label`).
       - Case-insensitive ASCII byte folding & slice equality (`ascii_lower_byte`,
         `eq_ignore_ascii_case_bytes`: reflexivity, symmetry, transitivity, length mismatch).
       - Missing-label filtering & write-plan gate (`should_add_missing_label`,
         `decide_issue_write`: closed/PR exclusion and missing-label gating).
    2. Pure glob tokenizer & DP transition decisions extracted from `glob.rs`, plus
       whole-pattern glob semantics (`Spec.globMatches`):
       - Token precedence (`**/` > `**` > `*` > literal) in `next_glob_token`.
       - `*` vs `/` boundary (`step_star`, `globMatches_star_single_iff`,
         `globMatches_star_rejects_slash`, negative control).
       - `**/` zero-directory match & directory-boundary match (`step_double_star_slash`,
         `globMatches_double_star_slash_zero_dir`, `globMatches_double_star_slash_dir`,
         `globMatches_double_star_slash_no_slash_eq`, negative controls).
       - `**` crossing `/` and literal byte exactness (`step_double_star`, `step_literal`).
    These functions are stateless pure decisions with no state transitions, ordering, or
    concurrency (Quint/MBT do not apply). -/

namespace IssueLabeler

open Aeneas Aeneas.Std Result issue_labeler_domain
open issue_labeler_domain.explicit_issue_type
open issue_labeler_domain.glob_token
open issue_labeler_domain.write_decision

private theorem getElem_idx_eq {α : Type} (l : List α) {i j : Nat}
    (hi : i < l.length) (hj : j < l.length) (h : i = j) :
    l[i]'hi = l[j]'hj := by
  subst h
  rfl

/-! ### 1. Classifier: explicit issue-type selection & cue/rule admission -/

/-- GitHub Issue Type API metadata takes strict precedence over any title/body cues when
    no existing issue-type label conflicts. -/
theorem select_explicit_issue_type_api_precedence
    (kind : ExplicitIssueType) (hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type (some kind) false false hasBug hasEnh = ok (some kind) := by
  cases kind <;> simp [classify.select_explicit_issue_type]

/-- An existing `enhancement` label is treated as explicit evidence and suppresses inferred
    `bug` cues (for example, a `fix(...)` title on an Enhancement Request). -/
theorem select_explicit_issue_type_existing_enhancement_suppresses_inferred
    (hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type none false true hasBug hasEnh = ok (some .Enhancement) := by
  simp [classify.select_explicit_issue_type]

/-- An existing `bug` label is treated as explicit evidence and suppresses inferred
    `enhancement` cues. -/
theorem select_explicit_issue_type_existing_bug_suppresses_inferred
    (hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type none true false hasBug hasEnh = ok (some .Bug) := by
  simp [classify.select_explicit_issue_type]

/-- Conflicting explicit evidence (both existing labels, or API type disagreeing with an
    existing issue-type label) suppresses emitting any conflicting type. -/
theorem select_explicit_issue_type_explicit_conflict_none
    (api : Option ExplicitIssueType) (hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type api true true hasBug hasEnh = ok none ∧
    classify.select_explicit_issue_type (some .Bug) false true hasBug hasEnh = ok none ∧
    classify.select_explicit_issue_type (some .Enhancement) true false hasBug hasEnh = ok none := by
  simp [classify.select_explicit_issue_type]

/-- Negative control: an issue already carrying `enhancement` never emits `Bug`. -/
theorem select_explicit_issue_type_existing_enhancement_never_bug
    (api : Option ExplicitIssueType) (exBug hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type api exBug true hasBug hasEnh ≠ ok (some .Bug) := by
  cases api with
  | none =>
    cases exBug <;> simp [classify.select_explicit_issue_type]
  | some k =>
    cases k <;> cases exBug <;> simp [classify.select_explicit_issue_type]

/-- Negative control: an issue already carrying `bug` never emits `Enhancement`. -/
theorem select_explicit_issue_type_existing_bug_never_enhancement
    (api : Option ExplicitIssueType) (exEnh hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type api true exEnh hasBug hasEnh ≠ ok (some .Enhancement) := by
  cases api with
  | none =>
    cases exEnh <;> simp [classify.select_explicit_issue_type]
  | some k =>
    cases k <;> cases exEnh <;> simp [classify.select_explicit_issue_type]

/-- Unambiguous bug cues select `Bug` when no explicit API type or existing type label is set. -/
theorem select_explicit_issue_type_bug_only :
    classify.select_explicit_issue_type none false false true false = ok (some .Bug) := by
  simp [classify.select_explicit_issue_type]

/-- Unambiguous enhancement cues select `Enhancement` when no explicit API type or existing type
    label is set. -/
theorem select_explicit_issue_type_enhancement_only :
    classify.select_explicit_issue_type none false false false true = ok (some .Enhancement) := by
  simp [classify.select_explicit_issue_type]

/-- Conflicting or absent title/body cues emit `none` (negative control for ambiguity). -/
theorem select_explicit_issue_type_conflict_and_absent_none :
    classify.select_explicit_issue_type none false false true true = ok none ∧
    classify.select_explicit_issue_type none false false false false = ok none := by
  simp [classify.select_explicit_issue_type]

/-- Exact characterization of when `select_explicit_issue_type` emits `Bug`. -/
theorem select_explicit_issue_type_bug_iff
    (api : Option ExplicitIssueType) (exBug exEnh hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type api exBug exEnh hasBug hasEnh = ok (some .Bug) ↔
      ((api = some .Bug ∨ exBug = true) ∧ api ≠ some .Enhancement ∧ exEnh = false) ∨
      (api = none ∧ exBug = false ∧ exEnh = false ∧ hasBug = true ∧ hasEnh = false) := by
  cases api with
  | none =>
    cases exBug <;> cases exEnh <;> cases hasBug <;> cases hasEnh <;>
      simp [classify.select_explicit_issue_type]
  | some k =>
    cases k <;> cases exBug <;> cases exEnh <;>
      simp [classify.select_explicit_issue_type]

/-- Exact characterization of when `select_explicit_issue_type` emits `Enhancement`. -/
theorem select_explicit_issue_type_enhancement_iff
    (api : Option ExplicitIssueType) (exBug exEnh hasBug hasEnh : Bool) :
    classify.select_explicit_issue_type api exBug exEnh hasBug hasEnh = ok (some .Enhancement) ↔
      ((api = some .Enhancement ∨ exEnh = true) ∧ api ≠ some .Bug ∧ exBug = false) ∨
      (api = none ∧ exBug = false ∧ exEnh = false ∧ hasBug = false ∧ hasEnh = true) := by
  cases api with
  | none =>
    cases exBug <;> cases exEnh <;> cases hasBug <;> cases hasEnh <;>
      simp [classify.select_explicit_issue_type]
  | some k =>
    cases k <;> cases exBug <;> cases exEnh <;>
      simp [classify.select_explicit_issue_type]

/-- Exact admission condition for `should_emit_label`: explicit issue types are emitted
    directly, while rule-governed labels require membership in `.github/labeler.yml` plus
    at least one path or cue match. -/
theorem should_emit_label_iff (allowed path cue explicitType : Bool) :
    classify.should_emit_label allowed path cue explicitType = ok true ↔
      explicitType = true ∨ (allowed = true ∧ (path = true ∨ cue = true)) := by
  cases allowed <;> cases path <;> cases cue <;> cases explicitType <;>
    simp [classify.should_emit_label]

/-- Explicit issue types (`bug` / `enhancement`) bypass the `.github/labeler.yml` allowlist. -/
theorem should_emit_label_explicit_bypasses_rules (allowed path cue : Bool) :
    classify.should_emit_label allowed path cue true = ok true := rfl

/-- Negative control: labels absent from `.github/labeler.yml` (such as severity, points,
    or queue controls) are never emitted by path or cue matches. -/
theorem should_emit_label_unlisted_rejected (path cue : Bool) :
    classify.should_emit_label false path cue false = ok false := rfl

/-- For allowlisted rules, path matches and cue matches combine additively without suppressing
    each other. -/
theorem should_emit_label_path_and_cue_additive (path cue : Bool) :
    classify.should_emit_label true path cue false = ok (path || cue) := by
  cases path <;> cases cue <;> rfl

/-! ### 2. Reconcile: case-insensitive missing-label filtering & write-plan gate -/

/-- `ascii_lower_byte` never overflows and matches `Spec.lowerAsciiNat` for every `u8`. -/
theorem ascii_lower_byte_spec (byte : U8) :
    reconcile.ascii_lower_byte byte ⦃ r => r.val = Spec.lowerAsciiNat byte.val ⦄ := by
  unfold reconcile.ascii_lower_byte
  split
  · rename_i hlt
    rw [WP.spec_ok]
    unfold Spec.lowerAsciiNat
    have hnot : ¬ (65 ≤ byte.val ∧ byte.val ≤ 90) := by scalar_tac
    rw [ite_eq_right hnot]
  · rename_i hnlt
    split
    · rename_i hle
      step as ⟨res, hres⟩
      unfold Spec.lowerAsciiNat
      have hcond : 65 ≤ byte.val ∧ byte.val ≤ 90 := by scalar_tac
      rw [ite_eq_left hcond]
      scalar_tac
    · rename_i hnle
      rw [WP.spec_ok]
      unfold Spec.lowerAsciiNat
      have hnot : ¬ (65 ≤ byte.val ∧ byte.val ≤ 90) := by scalar_tac
      rw [ite_eq_right hnot]

/-- Folding an ASCII byte to lowercase is idempotent. -/
theorem ascii_lower_byte_idempotent (byte : U8) :
    reconcile.ascii_lower_byte byte ⦃ r => reconcile.ascii_lower_byte r ⦃ r2 => r2 = r ⦄ ⦄ := by
  refine WP.spec_mono (ascii_lower_byte_spec byte) ?_
  intro r hr
  have hnot : ¬ (65 ≤ r.val ∧ r.val ≤ 90) := by
    unfold Spec.lowerAsciiNat at hr
    split at hr
    · scalar_tac
    · rename_i h
      rw [hr]
      exact h
  refine WP.spec_mono (ascii_lower_byte_spec r) ?_
  intro r2 hr2
  unfold Spec.lowerAsciiNat at hr2
  rw [ite_eq_right hnot] at hr2
  exact UScalar.eq_of_val_eq hr2

/-- Loop invariant for `eq_ignore_ascii_case_bytes_loop`. -/
theorem eq_ignore_ascii_case_bytes_loop_spec
    (left right : Slice U8) (hlen : left.length = right.length) :
    ∀ (n : Nat) (i : Usize) (allMatch : Bool), left.length - i.val = n →
      reconcile.eq_ignore_ascii_case_bytes_loop left right allMatch i ⦃ r =>
        (r = true ↔ allMatch = true ∧ ∀ j, i.val ≤ j → (h : j < left.length) →
          Spec.lowerAsciiNat left.val[j].val =
            Spec.lowerAsciiNat (right.val[j]'(by scalar_tac)).val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i allMatch hn
    rw [reconcile.eq_ignore_ascii_case_bytes_loop]
    have hnot : ¬ (i < Slice.len left) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h
      exact ⟨h, fun j hj hlt => by scalar_tac⟩
    · intro h
      exact h.1
  | succ k ih =>
    intro i allMatch hn
    rw [reconcile.eq_ignore_ascii_case_bytes_loop]
    have hlt : i < Slice.len left := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨x, hx⟩
    step with ascii_lower_byte_spec x as ⟨lx, hlx⟩
    step as ⟨y, hy⟩
    step with ascii_lower_byte_spec y as ⟨ly, hly⟩
    by_cases heq : lx = ly
    · have hnb : ¬ ((lx != ly) = true) := by simp [heq]
      rw [ite_eq_right hnb, bind_ok]
      step as ⟨i1, hi1⟩
      refine WP.spec_mono (ih i1 allMatch (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · rintro ⟨hprev, rest⟩
        refine ⟨hprev, fun j hji hjl => ?_⟩
        rcases Nat.lt_or_ge i.val j with hgt | hle
        · exact rest j (by scalar_tac) hjl
        · have hji' : j = i.val := Nat.le_antisymm hle hji
          subst hji'
          have hval : lx.val = ly.val := congrArg UScalar.val heq
          rw [← hx, ← hy, ← hlx, ← hly]
          exact hval
      · rintro ⟨hprev, hall⟩
        exact ⟨hprev, fun j hji hjl => hall j (by scalar_tac) hjl⟩
    · have hb : (lx != ly) = true := by simp [heq]
      rw [ite_eq_left hb, bind_ok]
      step as ⟨i1, hi1⟩
      refine WP.spec_mono (ih i1 false (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      simp only [Bool.false_eq_true, false_and, false_iff]
      rintro ⟨_, hall⟩
      apply heq
      apply UScalar.eq_of_val_eq
      rw [hlx, hly, hx, hy]
      exact hall i.val (Nat.le_refl i.val) (by scalar_tac)

/-- Total specification of `eq_ignore_ascii_case_bytes`: succeeds without panic and returns
    `true` iff both byte slices have identical ASCII-lowercased byte lists. -/
theorem eq_ignore_ascii_case_bytes_spec (left right : Slice U8) :
    reconcile.eq_ignore_ascii_case_bytes left right ⦃ r =>
      (r = true ↔
        left.val.map (fun b => Spec.lowerAsciiNat b.val) =
          right.val.map (fun b => Spec.lowerAsciiNat b.val)) ⦄ := by
  unfold reconcile.eq_ignore_ascii_case_bytes
  dsimp only
  split
  · rename_i hlen
    have hl : left.length = right.length := by scalar_tac
    refine WP.spec_mono (eq_ignore_ascii_case_bytes_loop_spec left right hl _ 0#usize true rfl) ?_
    intro r hr
    rw [hr]
    constructor
    · rintro ⟨_, hall⟩
      apply List.ext_getElem
      · simp [hl]
      · intro j h1 _
        simp only [List.getElem_map]
        exact hall j (Nat.zero_le j) (by simpa using h1)
    · intro heq
      refine ⟨rfl, fun j _ hj => ?_⟩
      have hmap :
          (left.val.map (fun b => Spec.lowerAsciiNat b.val))[j]'(by simpa using hj) =
            (right.val.map (fun b => Spec.lowerAsciiNat b.val))[j]'(by simpa [hl] using hj) :=
        List.getElem_of_eq heq (by simpa using hj)
      simpa only [List.getElem_map] using hmap
  · rename_i hlen
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro heq
    apply hlen
    apply UScalar.eq_of_val_eq
    have hmapLen := congrArg List.length heq
    simpa using hmapLen

/-- Reflexivity of case-insensitive label byte comparison. -/
theorem eq_ignore_ascii_case_bytes_refl (s : Slice U8) :
    reconcile.eq_ignore_ascii_case_bytes s s ⦃ r => r = true ⦄ := by
  refine WP.spec_mono (eq_ignore_ascii_case_bytes_spec s s) ?_
  intro r hr
  exact hr.mpr rfl

/-- Symmetry of case-insensitive label byte comparison. -/
theorem eq_ignore_ascii_case_bytes_symm (a b : Slice U8) :
    reconcile.eq_ignore_ascii_case_bytes a b ⦃ rab =>
      reconcile.eq_ignore_ascii_case_bytes b a ⦃ rba => rab = rba ⦄ ⦄ := by
  refine WP.spec_mono (eq_ignore_ascii_case_bytes_spec a b) ?_
  intro rab hrab
  refine WP.spec_mono (eq_ignore_ascii_case_bytes_spec b a) ?_
  intro rba hrba
  cases rab <;> cases rba
  · rfl
  · have hEq := hrba.mp rfl
    exact False.elim (Bool.false_ne_true (hrab.mpr hEq.symm))
  · have hEq := hrab.mp rfl
    exact False.elim (Bool.false_ne_true (hrba.mpr hEq.symm))
  · rfl

/-- Transitivity of case-insensitive label byte comparison. -/
theorem eq_ignore_ascii_case_bytes_trans (a b c : Slice U8) :
    reconcile.eq_ignore_ascii_case_bytes a b ⦃ rab =>
      reconcile.eq_ignore_ascii_case_bytes b c ⦃ rbc =>
        rab = true → rbc = true →
          reconcile.eq_ignore_ascii_case_bytes a c ⦃ rac => rac = true ⦄ ⦄ ⦄ := by
  refine WP.spec_mono (eq_ignore_ascii_case_bytes_spec a b) ?_
  intro rab hrab
  refine WP.spec_mono (eq_ignore_ascii_case_bytes_spec b c) ?_
  intro rbc hrbc hab hbc
  refine WP.spec_mono (eq_ignore_ascii_case_bytes_spec a c) ?_
  intro rac hrac
  exact hrac.mpr ((hrab.mp hab).trans (hrbc.mp hbc))

/-- Negative control: slices of different lengths never compare equal. -/
theorem eq_ignore_ascii_case_bytes_length_mismatch
    (a b : Slice U8) (hne : a.length ≠ b.length) :
    reconcile.eq_ignore_ascii_case_bytes a b = ok false := by
  unfold reconcile.eq_ignore_ascii_case_bytes
  dsimp only
  have hne_usize : Slice.len a ≠ Slice.len b := by
    intro h
    apply hne
    have hv := congrArg UScalar.val h
    simpa using hv
  rw [ite_eq_right hne_usize]

/-- A computed label is added iff it is not already present (case-insensitively). -/
theorem should_add_missing_label_iff (alreadyPresentCi : Bool) :
    reconcile.should_add_missing_label alreadyPresentCi = ok true ↔
      alreadyPresentCi = false := by
  cases alreadyPresentCi <;> simp [reconcile.should_add_missing_label]

/-- Closed issues always skip writes regardless of PR status or missing labels. -/
theorem decide_issue_write_closed (isPr hasMissing : Bool) :
    reconcile.decide_issue_write false isPr hasMissing = ok .SkipClosed := rfl

/-- Pull requests always skip writes regardless of missing labels. -/
theorem decide_issue_write_pr (hasMissing : Bool) :
    reconcile.decide_issue_write true true hasMissing = ok .SkipPullRequest := rfl

/-- Open non-PR issues with no missing labels skip writes. -/
theorem decide_issue_write_no_missing :
    reconcile.decide_issue_write true false false = ok .NoMissingLabels := rfl

/-- Exact characterization of when `decide_issue_write` authorizes adding labels. -/
theorem decide_issue_write_add_iff (isOpen isPr hasMissing : Bool) :
    reconcile.decide_issue_write isOpen isPr hasMissing = ok .AddLabels ↔
      isOpen = true ∧ isPr = false ∧ hasMissing = true := by
  cases isOpen <;> cases isPr <;> cases hasMissing <;> simp [reconcile.decide_issue_write]

/-! ### 3. Glob tokenizer & DP transitions extracted from `glob.rs` -/

/-- `next_glob_token` terminates (`none`) at or past the end of `pattern`. -/
theorem next_glob_token_at_end (pattern : Slice U8) (idx : Usize)
    (hge : pattern.length ≤ idx.val) :
    glob.next_glob_token pattern idx = ok none := by
  unfold glob.next_glob_token
  dsimp only
  have h : idx >= Slice.len pattern := by scalar_tac
  rw [ite_eq_left h]

/-- `**/` takes strict precedence over `**` and `*`, advancing by 3 bytes. -/
theorem next_glob_token_double_star_slash
    (pattern : Slice U8) (idx : Usize)
    (hrem : idx.val + 3 ≤ pattern.length)
    (h0 : pattern.val[idx.val]'(by scalar_tac) = 42#u8)
    (h1 : pattern.val[idx.val + 1]'(by scalar_tac) = 42#u8)
    (h2 : pattern.val[idx.val + 2]'(by scalar_tac) = 47#u8) :
    glob.next_glob_token pattern idx ⦃ r =>
      ∃ nextIdx, r = some (.DoubleStarSlash, nextIdx) ∧ nextIdx.val = idx.val + 3 ⦄ := by
  unfold glob.next_glob_token
  dsimp only
  have hnotge : ¬ (idx >= Slice.len pattern) := by scalar_tac
  rw [ite_eq_right hnotge]
  step as ⟨b0, hb0⟩
  have hb0_eq : b0 = 42#u8 := hb0.trans h0
  rw [ite_eq_left hb0_eq]
  step as ⟨rem, hrem_val⟩
  have hrem2 : rem >= 2#usize := by scalar_tac
  rw [ite_eq_left hrem2]
  step as ⟨i1, hi1⟩
  step as ⟨b1, hb1⟩
  have hb1_eq : b1 = 42#u8 :=
    hb1.trans ((getElem_idx_eq pattern.val _ _ (by scalar_tac)).trans h1)
  rw [ite_eq_left hb1_eq]
  have hrem3 : rem >= 3#usize := by scalar_tac
  rw [ite_eq_left hrem3]
  step as ⟨i2, hi2⟩
  step as ⟨b2, hb2⟩
  have hb2_eq : b2 = 47#u8 :=
    hb2.trans ((getElem_idx_eq pattern.val _ _ (by scalar_tac)).trans h2)
  rw [ite_eq_left hb2_eq]
  step as ⟨i3, hi3⟩
  exact ⟨i3, rfl, by scalar_tac⟩

/-- `**` at the end of a pattern emits `DoubleStar` and advances by 2 bytes. -/
theorem next_glob_token_double_star_at_end
    (pattern : Slice U8) (idx : Usize)
    (hlen : idx.val + 2 = pattern.length)
    (h0 : pattern.val[idx.val]'(by scalar_tac) = 42#u8)
    (h1 : pattern.val[idx.val + 1]'(by scalar_tac) = 42#u8) :
    glob.next_glob_token pattern idx ⦃ r =>
      ∃ nextIdx, r = some (.DoubleStar, nextIdx) ∧ nextIdx.val = idx.val + 2 ⦄ := by
  unfold glob.next_glob_token
  dsimp only
  have hnotge : ¬ (idx >= Slice.len pattern) := by scalar_tac
  rw [ite_eq_right hnotge]
  step as ⟨b0, hb0⟩
  have hb0_eq : b0 = 42#u8 := hb0.trans h0
  rw [ite_eq_left hb0_eq]
  step as ⟨rem, hrem_val⟩
  have hrem2 : rem >= 2#usize := by scalar_tac
  rw [ite_eq_left hrem2]
  step as ⟨i1, hi1⟩
  step as ⟨b1, hb1⟩
  have hb1_eq : b1 = 42#u8 :=
    hb1.trans ((getElem_idx_eq pattern.val _ _ (by scalar_tac)).trans h1)
  rw [ite_eq_left hb1_eq]
  have hnotrem3 : ¬ (rem >= 3#usize) := by scalar_tac
  rw [ite_eq_right hnotrem3]
  step as ⟨i2, hi2⟩
  exact ⟨i2, rfl, by scalar_tac⟩

/-- A single `*` followed by a non-`*` byte emits `Star` and advances by 1 byte. -/
theorem next_glob_token_star_before_other
    (pattern : Slice U8) (idx : Usize)
    (hrem : idx.val + 2 ≤ pattern.length)
    (h0 : pattern.val[idx.val]'(by scalar_tac) = 42#u8)
    (h1 : pattern.val[idx.val + 1]'(by scalar_tac) ≠ 42#u8) :
    glob.next_glob_token pattern idx ⦃ r =>
      ∃ nextIdx, r = some (.Star, nextIdx) ∧ nextIdx.val = idx.val + 1 ⦄ := by
  unfold glob.next_glob_token
  dsimp only
  have hnotge : ¬ (idx >= Slice.len pattern) := by scalar_tac
  rw [ite_eq_right hnotge]
  step as ⟨b0, hb0⟩
  have hb0_eq : b0 = 42#u8 := hb0.trans h0
  rw [ite_eq_left hb0_eq]
  step as ⟨rem, hrem_val⟩
  have hrem2 : rem >= 2#usize := by scalar_tac
  rw [ite_eq_left hrem2]
  step as ⟨i1, hi1⟩
  step as ⟨b1, hb1⟩
  have hb1_ne : b1 ≠ 42#u8 := by
    intro hEq
    apply h1
    exact ((getElem_idx_eq pattern.val _ _ (by scalar_tac)).symm.trans (hb1.symm.trans hEq))
  rw [ite_eq_right hb1_ne, WP.spec_ok]
  exact ⟨i1, rfl, by scalar_tac⟩

/-- Any non-`*` byte emits `Literal b` and advances by 1 byte. -/
theorem next_glob_token_literal
    (pattern : Slice U8) (idx : Usize)
    (hlt : idx.val < pattern.length)
    (h0 : pattern.val[idx.val]'hlt ≠ 42#u8) :
    glob.next_glob_token pattern idx ⦃ r =>
      ∃ nextIdx, r = some (.Literal (pattern.val[idx.val]'hlt), nextIdx) ∧
        nextIdx.val = idx.val + 1 ⦄ := by
  unfold glob.next_glob_token
  dsimp only
  have hnotge : ¬ (idx >= Slice.len pattern) := by scalar_tac
  rw [ite_eq_right hnotge]
  step as ⟨b0, hb0⟩
  have hb0_ne : b0 ≠ 42#u8 := by
    intro hEq
    exact h0 (hb0.symm.trans hEq)
  rw [ite_eq_right hb0_ne]
  step as ⟨i1, hi1⟩
  exact ⟨i1, by rw [hb0], by scalar_tac⟩

/-- `step_literal` advances iff `prev_dp` holds and `ch = byte`. -/
theorem step_literal_iff (prev : Bool) (byte ch : U8) :
    glob.step_literal prev byte ch = ok true ↔ prev = true ∧ ch = byte := by
  cases prev <;> simp [glob.step_literal]

/-- Negative control: `step_literal` always rejects a mismatched byte. -/
theorem step_literal_mismatch_negative_control (prev : Bool) (byte ch : U8) (hne : ch ≠ byte) :
    glob.step_literal prev byte ch = ok false := by
  cases prev with
  | false => rfl
  | true => simp [glob.step_literal, hne]

/-- `*` vs `/` boundary on the extracted DP transition: encountering `'/'` (`47#u8`) ALWAYS
    resets `next_active` to `false`, preventing `*` from crossing a path separator. -/
theorem step_star_slash_boundary (active dp_j : Bool) :
    glob.step_star active dp_j true 47#u8 = ok (active || dp_j, false) := by
  cases active <;> cases dp_j <;> simp [glob.step_star]

/-- `*` propagates `active || dp_j` across every non-`'/'` byte. -/
theorem step_star_non_slash (active dp_j : Bool) (ch : U8) (hne : ch ≠ 47#u8) :
    glob.step_star active dp_j true ch = ok (active || dp_j, active || dp_j) := by
  cases active <;> cases dp_j <;> simp [glob.step_star, hne]

/-- `**` propagates unconditionally across all bytes, including `'/'`. -/
theorem step_double_star_spec (active dp_j : Bool) :
    glob.step_double_star active dp_j = ok (active || dp_j, active || dp_j) := by
  cases active <;> cases dp_j <;> rfl

/-- `**/` zero-directory match on the extracted DP transition: whenever `dp_j = true`,
    `mark_j` is unconditionally `true` (matching zero directories without consuming input). -/
theorem step_double_star_slash_zero_dir (seen hasChar : Bool) (ch : U8) :
    glob.step_double_star_slash seen true hasChar ch =
      ok (true, hasChar && decide (ch = 47#u8), true) := by
  cases seen <;> cases hasChar <;> simp [glob.step_double_star_slash]

/-- `**/` directory-boundary match on the extracted DP transition: `mark_next` fires iff a
    match was seen and the current byte is `'/'` (`47#u8`). -/
theorem step_double_star_slash_dir_boundary (seen dp_j : Bool) (ch : U8) :
    glob.step_double_star_slash seen dp_j true ch =
      ok (dp_j, (seen || dp_j) && decide (ch = 47#u8), seen || dp_j) := by
  cases seen <;> cases dp_j <;> simp [glob.step_double_star_slash]

/-- Negative control: `**/` never advances past a non-`'/'` byte. -/
theorem step_double_star_slash_rejects_non_slash
    (seen dp_j : Bool) (ch : U8) (hne : ch ≠ 47#u8) :
    glob.step_double_star_slash seen dp_j true ch = ok (dp_j, false, seen || dp_j) := by
  cases seen with
  | false =>
    cases dp_j with
    | false => simp [glob.step_double_star_slash]
    | true => simp [glob.step_double_star_slash, hne]
  | true =>
    cases dp_j <;> simp [glob.step_double_star_slash, hne]

/-! ### 4. Whole-pattern glob matching properties & negative controls (`Spec.globMatches`) -/

private theorem matchStar_empty_iff (text : List Nat) :
    Spec.matchStar (fun s => s.isEmpty) text = true ↔ Spec.slashByte ∉ text := by
  induction text with
  | nil =>
    simp [Spec.matchStar]
  | cons c cs ih =>
    simp only [Spec.matchStar, List.isEmpty_cons, Bool.false_or, Bool.and_eq_true,
      decide_eq_true_eq, List.mem_cons, not_or]
    rw [ih]
    exact ⟨fun ⟨hne, hrest⟩ => ⟨Ne.symm hne, hrest⟩, fun ⟨hne, hrest⟩ => ⟨Ne.symm hne, hrest⟩⟩

/-- `*` matches a path iff the path contains no `'/'` byte (`47`). -/
theorem globMatches_star_single_iff (text : List Nat) :
    Spec.globMatches [.star] text = true ↔ Spec.slashByte ∉ text :=
  matchStar_empty_iff text

/-- `*` vs `/` boundary: any path containing `'/'` is rejected by a single `*`. -/
theorem globMatches_star_rejects_slash (text : List Nat) (h : Spec.slashByte ∈ text) :
    Spec.globMatches [.star] text = false := by
  by_cases hm : Spec.globMatches [.star] text = true
  · exact False.elim ((globMatches_star_single_iff text).mp hm h)
  · cases hval : Spec.globMatches [.star] text
    · rfl
    · exact False.elim (hm hval)

private theorem matchDoubleStar_empty (text : List Nat) :
    Spec.matchDoubleStar (fun s => s.isEmpty) text = true := by
  induction text with
  | nil => rfl
  | cons _ cs ih =>
    simp only [Spec.matchDoubleStar, ih, Bool.or_true]

/-- `**` matches every byte sequence, including paths with `'/'`. -/
theorem globMatches_double_star_any (text : List Nat) :
    Spec.globMatches [.doubleStar] text = true :=
  matchDoubleStar_empty text

/-- `**/` zero-directory match: `**/<rest>` matches any path matched by `<rest>` directly. -/
theorem globMatches_double_star_slash_zero_dir
    (rest : List Spec.SpecToken) (text : List Nat)
    (h : Spec.globMatches rest text = true) :
    Spec.globMatches (.doubleStarSlash :: rest) text = true := by
  simp only [Spec.globMatches, h, Bool.true_or]

private theorem matchAfterSlash_append (cont : List Nat → Bool) (pre suf : List Nat)
    (h : cont suf = true) :
    Spec.matchAfterSlash cont (pre ++ Spec.slashByte :: suf) = true := by
  induction pre with
  | nil =>
    simp [Spec.matchAfterSlash, h]
  | cons _ ps ih =>
    simp only [List.cons_append, Spec.matchAfterSlash, ih, Bool.or_true]

/-- `**/` directory-prefix match: `**/<rest>` matches `<prefix>/<suffix>` whenever `<rest>`
    matches `<suffix>`. -/
theorem globMatches_double_star_slash_dir
    (pre suf : List Nat) (rest : List Spec.SpecToken)
    (h : Spec.globMatches rest suf = true) :
    Spec.globMatches (.doubleStarSlash :: rest) (pre ++ Spec.slashByte :: suf) = true := by
  simp only [Spec.globMatches, matchAfterSlash_append (Spec.globMatches rest) pre suf h,
    Bool.or_true]

private theorem matchAfterSlash_false_of_not_mem (cont : List Nat → Bool) (text : List Nat)
    (h : Spec.slashByte ∉ text) :
    Spec.matchAfterSlash cont text = false := by
  induction text with
  | nil => rfl
  | cons c cs ih =>
    have hne : c ≠ Spec.slashByte := fun hEq => h (List.mem_cons.mpr (Or.inl hEq.symm))
    have hrest : Spec.slashByte ∉ cs := fun hmem => h (List.mem_cons.mpr (Or.inr hmem))
    simp only [Spec.matchAfterSlash, decide_eq_false hne, Bool.false_and, Bool.false_or]
    exact ih hrest

/-- Negative-control reduction for `**/`: when `text` contains no `'/'`, `**/<rest>` behaves
    identically to `<rest>` and cannot absorb non-slash prefixes. -/
theorem globMatches_double_star_slash_no_slash_eq
    (rest : List Spec.SpecToken) (text : List Nat) (h : Spec.slashByte ∉ text) :
    Spec.globMatches (.doubleStarSlash :: rest) text = Spec.globMatches rest text := by
  simp only [Spec.globMatches, matchAfterSlash_false_of_not_mem (Spec.globMatches rest) text h,
    Bool.or_false]

/-- Concrete witness & negative control for `*` vs `/` boundary:
    `*.rs` matches `a.rs` (`[97, 46, 114, 115]`) and rejects `d/a.rs` (`[100, 47, 97, 46, 114, 115]`). -/
theorem glob_star_boundary_cases :
    let pat := [Spec.SpecToken.star, .literal 46, .literal 114, .literal 115]
    Spec.globMatches pat [97, 46, 114, 115] = true ∧
    Spec.globMatches pat [100, 47, 97, 46, 114, 115] = false :=
  ⟨rfl, rfl⟩

/-- Concrete witness & negative controls for `**/` zero-directory and nested-directory matching:
    `**/*.md` matches `a.md` (zero directories) and `d/a.md` (nested directory), rejects `a.rs`,
    and `**/a` rejects `ba` (no `'/'` boundary). -/
theorem glob_double_star_slash_cases :
    let mdPat := [Spec.SpecToken.doubleStarSlash, .star, .literal 46, .literal 109, .literal 100]
    Spec.globMatches mdPat [97, 46, 109, 100] = true ∧
    Spec.globMatches mdPat [100, 47, 97, 46, 109, 100] = true ∧
    Spec.globMatches mdPat [97, 46, 114, 115] = false ∧
    Spec.globMatches [Spec.SpecToken.doubleStarSlash, .literal 97] [98, 97] = false :=
  ⟨rfl, rfl, rfl, rfl⟩

/-- Concrete witness & negative control for directory prefix `a/**`:
    matches `a/x/y` and rejects `ab/x`. -/
theorem glob_double_star_prefix_cases :
    let pat := [Spec.SpecToken.literal 97, .literal 47, .doubleStar]
    Spec.globMatches pat [97, 47, 120, 47, 121] = true ∧
    Spec.globMatches pat [97, 98, 47, 120] = false :=
  ⟨rfl, rfl⟩

end IssueLabeler
