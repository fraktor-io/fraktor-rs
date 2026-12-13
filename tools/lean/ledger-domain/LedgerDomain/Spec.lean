/-
Specifications of the generated ledger model: what "no problem" means for the
problem records, stated once over the generated types.
-/
import HeavyQueueGuard
import LedgerDomain.Funs
open Aeneas Aeneas.Std Result

namespace ledger_domain
open domain

/-- `rollup.not_built_problems` reported nothing. -/
def RollupClean (p : rollup_problems.RollupProblems) : Prop :=
  p.triage_not_mapping = false ∧ p.cases_not_mapping = false ∧ p.triage_kind_not_not_built = false
  ∧ p.triage_reason_blank = false ∧ p.not_built_empty = false ∧ p.ported_not_zero = false
  ∧ p.passing_not_zero = false ∧ p.total_not_positive = false ∧ p.total_differs_from_records = false
  ∧ p.excluded_on_not_built_node = false ∧ p.not_built_not_list = false ∧ p.invalid_not_built = 0#u32
  ∧ p.not_built_duplicate = false ∧ p.excluded_not_list = false ∧ p.unapproved_excluded = 0#u32
  ∧ p.excluded_duplicate = false ∧ p.cross_duplicate = false ∧ p.negative_counts = false
  ∧ p.ported_differs_from_passing = false ∧ p.sum_mismatch = false ∧ p.counts_not_integers = false

theorem ite_ok_false_eq_ok_true {c : Prop} [Decidable c] {e : Result Bool} :
    ((if c then ok false else e) = ok true) ↔ (¬ c ∧ e = ok true) := by
  split <;> simp [*]

theorem ite_else_ok_false_eq_ok_true {c : Prop} [Decidable c] {e : Result Bool} :
    ((if c then e else ok false) = ok true) ↔ (c ∧ e = ok true) := by
  split <;> simp [*]

theorem ite_ok_then {c : Prop} [Decidable c] {x : Bool} {e : Result Bool} (h : ∃ b, e = ok b) :
    ∃ b, (if c then ok x else e) = ok b := by
  split
  · exact ⟨x, rfl⟩
  · exact h

theorem ite_ok_else {c : Prop} [Decidable c] {x : Bool} {e : Result Bool} (h : ∃ b, e = ok b) :
    ∃ b, (if c then e else ok x) = ok b := by
  split
  · exact h
  · exact ⟨x, rfl⟩

/- Every branch of `is_empty` returns `ok`: walk the chain of `if`s. -/
theorem is_empty_ok (p : rollup_problems.RollupProblems) :
    ∃ b, rollup_problems.RollupProblems.is_empty p = ok b := by
  unfold rollup_problems.RollupProblems.is_empty
  repeat (first | exact ⟨_, rfl⟩ | apply ite_ok_then | apply ite_ok_else)

/- `is_empty` is a chain of `if`s that return false; it returns true exactly
when every condition is false, which is `RollupClean`. -/
theorem is_empty_eq_ok_true (p : rollup_problems.RollupProblems) :
    rollup_problems.RollupProblems.is_empty p = ok true ↔ RollupClean p := by
  unfold rollup_problems.RollupProblems.is_empty RollupClean
  simp only [ite_ok_false_eq_ok_true, ite_else_ok_false_eq_ok_true, ok.injEq, Bool.not_eq_true, decide_eq_true_eq]

@[step]
theorem is_empty_spec (p : rollup_problems.RollupProblems) :
    rollup_problems.RollupProblems.is_empty p ⦃ b => (b = true ↔ RollupClean p) ⦄ := by
  obtain ⟨b, hb⟩ := is_empty_ok p
  rw [hb, WP.spec_ok, ← is_empty_eq_ok_true, hb, ok.injEq]

/-- Python's `bool(value)` of a record list field is false. -/
def ListFalsy : record_list.RecordList → Prop
  | .Missing => True
  | .NotList truthy => truthy = false
  | .List e => e.len = 0#u32

/-- Python's `bool(cases.get("excluded"))` is false. -/
def excludedFalsy (c : case_facts.CaseFacts) : Prop := ListFalsy c.excluded

/-- What a not_built node must record to be done. -/
def NotBuiltDone (n : node_facts.NodeFacts) : Prop :=
  ∃ c t total, n.cases = some c ∧ c.not_built = record_list.RecordList.List t
    ∧ c.total = count.Count.Value total ∧ total.val = t.len.val ∧ 0 < t.len.val
    ∧ c.ported = count.Count.Value 0#i64 ∧ c.passing = count.Count.Value 0#i64
    ∧ t.invalid = 0#u32 ∧ t.duplicate_names = false
    ∧ excludedFalsy c ∧ n.triage = some ⟨true, true⟩

theorem clean_eq : rollup_problems.RollupProblems.clean = ok
    ⟨false, false, false, false, false, false, false, false, false, false, false, 0#u32, false, false,
      0#u32, false, false, false, false, false, false⟩ := rfl

@[step]
theorem is_zero_spec (c : count.Count) :
    count.Count.is_zero c ⦃ b => (b = false ↔ c ≠ count.Count.Value 0#i64) ⦄ := by
  unfold count.Count.is_zero
  split <;> simp

@[step]
theorem is_truthy_spec (l : record_list.RecordList) :
    record_list.RecordList.is_truthy l ⦃ b => (b = false ↔ ListFalsy l) ⦄ := by
  unfold record_list.RecordList.is_truthy
  rcases l with _ | _ | e <;> simp [ListFalsy]
  constructor <;> intro h <;> scalar_tac

attribute [local step] UScalar.hcast_inBounds_spec

/-
A not_built node with no problem: triage is a mapping saying not_built with a
reason, cases is a mapping, not_built is a non-empty list whose length equals
an integer total, ported and passing are the integer 0, excluded is falsy, and
every not_built record passes.
-/
theorem of_not_built_spec (n : node_facts.NodeFacts) :
    rollup_problems.RollupProblems.of_not_built n ⦃ p => RollupClean p → NotBuiltDone n ⦄ := by
  obtain ⟨st, triage, cases, carried, malformed, ignored⟩ := n
  unfold rollup_problems.RollupProblems.of_not_built
  rw [clean_eq]
  rcases triage with _ | ⟨k, r⟩ <;> rcases cases with _ | ⟨total, ported, passing, excl, nb, cross⟩
  all_goals try (rcases nb with _ | _ | t)
  all_goals simp [RollupClean, case_facts.CaseFacts.empty]
  all_goals by_cases hl : t.len = 0#u32
  all_goals simp [hl]
  all_goals rcases total with _ | _ | tv <;> simp
  all_goals try (by_cases ht : tv.val ≤ 0 <;> simp [ht])
  all_goals step*
  intros
  simp [NotBuiltDone, excludedFalsy, *] at *
  refine ⟨?_, ?_, ?_, ?_, by assumption, by assumption, by assumption⟩
  · subst_vars; scalar_tac
  · scalar_tac
  · by_contra h; have := b1_post.mpr h; simp [*] at *
  · by_contra h; have := b2_post.mpr h; simp [*] at *

/-- The number of records `rollup.py` counts in a list field, 0 when it is not a list. -/
def listed : record_list.RecordList → Int
  | .List t => t.len.val
  | _ => 0

/-- The excluded records pass `rollup.py`: none, or a list whose records all
pass, no name repeated and none shared with the not_built records. -/
def ExcludedClean (c : case_facts.CaseFacts) : Prop :=
  match c.excluded with
  | .Missing => True
  | .NotList _ => False
  | .List e => e.invalid = 0#u32 ∧ e.duplicate_names = false ∧ c.cross_duplicate = false

/-- What a green node that lists not_built records must record to be done. -/
def MixedDone (c : case_facts.CaseFacts) (t : record_tally.RecordTally) : Prop :=
  ∃ total ported passing, c.total = count.Count.Value total ∧ c.ported = count.Count.Value ported
    ∧ c.passing = count.Count.Value passing ∧ ported = passing
    ∧ 0 ≤ total.val ∧ 0 ≤ passing.val
    ∧ total.val = passing.val + listed c.excluded + t.len.val
    ∧ t.invalid = 0#u32 ∧ t.duplicate_names = false ∧ ExcludedClean c

attribute [local step] IScalar.cast_inBounds_spec

/-- `(total, ported, passing)` when all three counts are integers. -/
def intCounts (c : case_facts.CaseFacts) : Option (I64 × I64 × I64) :=
  match c.total, c.ported, c.passing with
  | .Value t, .Value po, .Value pa => some (t, po, pa)
  | _, _, _ => none

@[step]
theorem integer_counts_spec (c : case_facts.CaseFacts) :
    rollup_problems.integer_counts c ⦃ o => o = intCounts c ⦄ := by
  unfold rollup_problems.integer_counts intCounts
  rcases c with ⟨t, po, pa, _, _, _⟩
  rcases t <;> rcases po <;> rcases pa <;> simp

@[step]
theorem excluded_len_spec (l : record_list.RecordList) :
    rollup_problems.excluded_len l ⦃ n => (n.val : Int) = listed l ⦄ := by
  unfold rollup_problems.excluded_len listed
  rcases l <;> simp

@[step]
theorem excluded_not_list_spec (l : record_list.RecordList) :
    rollup_problems.excluded_not_list l ⦃ b => (b = false ↔ ∀ x, l ≠ .NotList x) ⦄ := by
  unfold rollup_problems.excluded_not_list
  rcases l <;> simp

@[step]
theorem excluded_invalid_spec (l : record_list.RecordList) :
    rollup_problems.excluded_invalid l ⦃ i => ∀ e, l = .List e → i = e.invalid ⦄ := by
  unfold rollup_problems.excluded_invalid
  rcases l <;> simp

@[step]
theorem excluded_duplicate_spec (l : record_list.RecordList) :
    rollup_problems.excluded_duplicate l ⦃ b => ∀ e, l = .List e → b = e.duplicate_names ⦄ := by
  unfold rollup_problems.excluded_duplicate
  rcases l <;> simp

@[step]
theorem excluded_cross_spec (c : case_facts.CaseFacts) :
    rollup_problems.excluded_cross c ⦃ b => ∀ e, c.excluded = .List e → b = c.cross_duplicate ⦄ := by
  unfold rollup_problems.excluded_cross
  split <;> simp [*]

@[step]
theorem mixed_negative_spec (c : case_facts.CaseFacts) :
    rollup_problems.mixed_negative c ⦃ b => (b = false ↔
      ∀ t po pa, intCounts c = some (t, po, pa) → 0 ≤ t.val ∧ 0 ≤ po.val ∧ 0 ≤ pa.val) ⦄ := by
  unfold rollup_problems.mixed_negative
  step
  subst_vars
  rcases h : intCounts c with _ | ⟨t, po, pa⟩ <;> simp
  split_ifs <;> simp [*]
  scalar_tac

@[step]
theorem mixed_ported_differs_spec (c : case_facts.CaseFacts) :
    rollup_problems.mixed_ported_differs c ⦃ b => (b = false ↔
      ∀ t po pa, intCounts c = some (t, po, pa) → po = pa) ⦄ := by
  unfold rollup_problems.mixed_ported_differs
  step
  subst_vars
  rcases h : intCounts c with _ | ⟨t, po, pa⟩ <;> simp

@[step]
theorem mixed_sum_mismatch_spec (c : case_facts.CaseFacts) (len : U32) :
    rollup_problems.mixed_sum_mismatch c len ⦃ b => (b = false ↔
      ∀ t po pa, intCounts c = some (t, po, pa) → t.val = pa.val + listed c.excluded + len.val) ⦄ := by
  unfold rollup_problems.mixed_sum_mismatch
  step
  subst_vars
  rcases h : intCounts c with _ | ⟨t, po, pa⟩ <;> simp
  step*

/-- `MixedDone` without existentials, the form `step` can carry. -/
def MixedFacts (c : case_facts.CaseFacts) (t : record_tally.RecordTally) : Prop :=
  intCounts c ≠ none
  ∧ (∀ total po pa, intCounts c = some (total, po, pa) →
      po = pa ∧ 0 ≤ total.val ∧ 0 ≤ pa.val ∧ total.val = pa.val + listed c.excluded + t.len.val)
  ∧ t.invalid = 0#u32 ∧ t.duplicate_names = false
  ∧ (∀ x, c.excluded ≠ .NotList x)
  ∧ (∀ e, c.excluded = .List e → e.invalid = 0#u32 ∧ e.duplicate_names = false
      ∧ c.cross_duplicate = false)

theorem MixedFacts.done {c : case_facts.CaseFacts} {t : record_tally.RecordTally} (h : MixedFacts c t) :
    MixedDone c t := by
  obtain ⟨hsome, hcounts, hi, hd, hnl, hl⟩ := h
  rcases hc : intCounts c with _ | ⟨total, po, pa⟩
  · exact absurd hc hsome
  obtain ⟨hp, ht0, hpa0, hsum⟩ := hcounts total po pa hc
  have hv : c.total = .Value total ∧ c.ported = .Value po ∧ c.passing = .Value pa := by
    unfold intCounts at hc
    split at hc
    · rename_i ht hpo hpas
      simp only [Option.some.injEq, Prod.mk.injEq] at hc
      obtain ⟨rfl, rfl, rfl⟩ := hc
      exact ⟨ht, hpo, hpas⟩
    · simp at hc
  refine ⟨total, po, pa, hv.1, hv.2.1, hv.2.2, hp, ht0, hpa0, hsum, hi, hd, ?_⟩
  unfold ExcludedClean
  rcases hx : c.excluded with _ | x | e
  · trivial
  · exact absurd hx (hnl x)
  · exact hl e hx

/-
A mixed node with no problem: every field `of_mixed` sets comes from one of the
helpers above, so their specs give the counts, the sum and the records.
-/
theorem of_mixed_facts_spec (c : case_facts.CaseFacts) (t : record_tally.RecordTally) (n : node_facts.NodeFacts)
    (hc : n.cases = some c) (hl : c.not_built = .List t) :
    rollup_problems.RollupProblems.of_mixed n ⦃ p => RollupClean p → MixedFacts c t ⦄ := by
  obtain ⟨st, triage, cases, carried, malformed, ignored⟩ := n
  simp only at hc
  subst hc
  unfold rollup_problems.RollupProblems.of_mixed
  rw [clean_eq]
  simp [hl, RollupClean, MixedFacts]
  step*
  intro _ _ _ _ _ _ _ _ _ _ _ hi hd hb hi0 hb1 hb2 hb3 hb4 hb5 ho
  subst o_post
  refine ⟨by simpa [Option.isSome_iff_ne_none] using ho, ?_, hi, hd, b_post.mp hb false, b_post.mp hb true, ?_⟩
  · intro total po pa h
    exact ⟨b4_post.mp hb4 _ _ _ h, (b3_post.mp hb3 _ _ _ h).1, (b3_post.mp hb3 _ _ _ h).2.2,
      b5_post.mp hb5 _ _ _ h⟩
  · intro e he
    exact ⟨(i_post e he) ▸ hi0, (b1_post e he) ▸ hb1, (b2_post e he) ▸ hb2⟩

theorem of_mixed_spec (n : node_facts.NodeFacts) (c : case_facts.CaseFacts) (t : record_tally.RecordTally)
    (hc : n.cases = some c) (hl : c.not_built = .List t) :
    rollup_problems.RollupProblems.of_mixed n ⦃ p => RollupClean p → MixedDone c t ⦄ :=
  WP.spec_mono (of_mixed_facts_spec c t n hc hl) (fun _ h hclean => (h hclean).done)

/-- `of_mixed` returns for every node. -/
theorem of_mixed_total (n : node_facts.NodeFacts) :
    rollup_problems.RollupProblems.of_mixed n ⦃ _ => True ⦄ := by
  obtain ⟨st, triage, cases, carried, malformed, ignored⟩ := n
  unfold rollup_problems.RollupProblems.of_mixed
  rw [clean_eq]
  rcases cases with _ | c
  · simp
  rcases hnb : c.not_built with _ | _ | t <;> simp [hnb]
  step*

@[step]
theorem counts_as_done_spec (s : status.Status) :
    status.Status.counts_as_done s ⦃ b => (b = true ↔ s ≠ status.Status.Other) ⦄ := by
  unfold status.Status.counts_as_done
  rcases s <;> simp

end ledger_domain
