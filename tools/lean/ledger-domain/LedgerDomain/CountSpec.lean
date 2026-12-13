/-
`ledger_node_check._check_counts` and the green check on `#[ignore]` (#1609) on
the generated model: what a green node that passes must record.
-/
import HeavyQueueGuard
import LedgerDomain.Spec
open Aeneas Aeneas.Std Result

namespace ledger_domain
open domain

attribute [local step] UScalar.hcast_inBounds_spec

/-- `_approved_count`: the record count when every record passes, else none. -/
def approvedOpt : record_list.RecordList → Option U32
  | .Missing => some 0#u32
  | .NotList _ => none
  | .List t => if t.invalid = 0#u32 ∧ t.duplicate_names = false then some t.len else none

@[step]
theorem strictly_approved_count_spec (l : record_list.RecordList) :
    record_list.RecordList.strictly_approved_count l ⦃ o => o = approvedOpt l ⦄ := by
  unfold record_list.RecordList.strictly_approved_count approvedOpt
  rcases l with _ | _ | t <;> simp
  unfold record_tally.RecordTally.strictly_approved
  by_cases h : t.invalid = 0#u32 <;> cases t.duplicate_names <;> simp [h]

@[step]
theorem or_zero_spec (o : Option U32) :
    count_problems.or_zero o ⦃ n => ∀ m, o = some m → n = m ⦄ := by
  unfold count_problems.or_zero
  rcases o <;> simp

/- The sum is taken in i128, where none of the four values can overflow it. -/
@[step]
theorem sum_mismatch_spec (total ported : I64) (excluded notBuilt : U32) :
    count_problems.sum_mismatch total ported excluded notBuilt ⦃ b => b = false →
      total.val = ported.val + excluded.val + notBuilt.val ⦄ := by
  unfold count_problems.sum_mismatch
  step*

/-- The green checks of `_check_counts` reported nothing. -/
def GreenClean (g : count_problems.GreenProblems) : Prop :=
  g.needs_integers = false ∧ g.passing_differs = false ∧ g.excluded_unapproved = false
  ∧ g.not_built_unapproved = false ∧ g.sum_mismatch = false ∧ g.below_carried = false

/-- What the green checks give, without existentials. -/
def GreenFacts (c : case_facts.CaseFacts) (carried : U32) : Prop :=
  intCounts c ≠ none ∧ approvedOpt c.excluded ≠ none ∧ approvedOpt c.not_built ≠ none
  ∧ ∀ t po pa, intCounts c = some (t, po, pa) → pa = po ∧ carried.val ≤ po.val
    ∧ ∀ ex nb, approvedOpt c.excluded = some ex → approvedOpt c.not_built = some nb →
      t.val = po.val + ex.val + nb.val

@[step]
theorem green_problems_spec (c : case_facts.CaseFacts) (carried : U32) :
    count_problems.green_problems c carried ⦃ g => GreenClean g → GreenFacts c carried ⦄ := by
  unfold count_problems.green_problems count_problems.GreenProblems.clean
  rcases c with ⟨total, ported, passing, excl, nb, cross⟩
  rcases total with _ | _ | t <;> rcases ported with _ | _ | po <;> rcases passing with _ | _ | pa
  all_goals simp [GreenClean]
  step*
  intro _ hpa hex hnb hsum hcar
  subst excluded_post not_built_post
  simp only [GreenFacts, intCounts]
  refine ⟨by simp, by simpa [Option.isSome_iff_ne_none] using hex, by simpa [Option.isSome_iff_ne_none] using hnb, ?_⟩
  intro t' po' pa' h
  simp only [Option.some.injEq, Prod.mk.injEq] at h
  obtain ⟨rfl, rfl, rfl⟩ := h
  refine ⟨by simpa using hpa, by simp at hcar; scalar_tac, ?_⟩
  intro ex nbn hex' hnb'
  rw [i_post ex hex', i1_post nbn hnb'] at b2_post
  exact b2_post hsum

/-- Which green checks fire, for integer counts: the direction the gap witnesses need. -/
theorem green_problems_flags (c : case_facts.CaseFacts) (carried : U32) :
    count_problems.green_problems c carried ⦃ g => ∀ t po pa, intCounts c = some (t, po, pa) →
      (g.passing_differs = true ↔ pa ≠ po)
      ∧ (g.excluded_unapproved = true ↔ approvedOpt c.excluded = none) ⦄ := by
  unfold count_problems.green_problems count_problems.GreenProblems.clean
  rcases c with ⟨total, ported, passing, excl, nb, cross⟩
  rcases total with _ | _ | t <;> rcases ported with _ | _ | po <;> rcases passing with _ | _ | pa
  all_goals simp [intCounts]
  step*
  subst excluded_post
  simp [Option.isNone_iff_eq_none]

@[step]
theorem is_negative_spec (c : count.Count) :
    count.Count.is_negative c ⦃ b => (b = false ↔ ∀ v, c = count.Count.Value v → 0 ≤ v.val) ⦄ := by
  unfold count.Count.is_negative
  rcases c with _ | _ | v <;> simp

@[step]
theorem is_non_null_non_integer_spec (c : count.Count) :
    count.Count.is_non_null_non_integer c ⦃ _ => True ⦄ := by
  unfold count.Count.is_non_null_non_integer
  rcases c <;> simp

@[step]
theorem exceeds_spec (a b : count.Count) : count_problems.exceeds a b ⦃ _ => True ⦄ := by
  unfold count_problems.exceeds
  rcases a <;> rcases b <;> simp

@[step]
theorem total_equals_spec (t : count.Count) (computed : Option I64) :
    count_problems.total_equals t computed ⦃ _ => True ⦄ := by
  unfold count_problems.total_equals
  rcases t <;> rcases computed <;> simp

@[step]
theorem ported_required_spec (c : case_facts.CaseFacts) (computed : Option I64) (unstarted : Bool) :
    count_problems.ported_required c computed unstarted ⦃ _ => True ⦄ := by
  unfold count_problems.ported_required
  split
  · split <;> step*
  · simp
  · simp

@[step]
theorem ported_differs_from_equation_spec (ported : count.Count) (computed : Option I64) :
    count_problems.ported_differs_from_equation ported computed ⦃ b => b = false →
      ∀ v, ported = count.Count.Value v → computed = some v ⦄ := by
  unfold count_problems.ported_differs_from_equation
  rcases ported with _ | _ | v <;> rcases computed with _ | c <;> simp
  intro h; exact h.symm

@[step]
theorem ignored_green_tests_spec (n : node_facts.NodeFacts) :
    node_facts.NodeFacts.ignored_green_tests n ⦃ i =>
      n.status = status.Status.Green → i = n.ignored_counted ⦄ := by
  unfold node_facts.NodeFacts.ignored_green_tests
  split <;> simp [*]

/-- `_check_counts` and the green check on `#[ignore]` reported nothing. -/
def CountClean (p : count_problems.CountProblems) : Prop :=
  p.total_not_integer = false ∧ p.ported_not_integer = false ∧ p.passing_not_integer = false
  ∧ p.negative_counts = false ∧ p.ported_required = false ∧ p.ported_differs_from_equation = false
  ∧ p.ported_exceeds_total = false ∧ p.passing_exceeds_ported = false ∧ p.green_needs_integers = false
  ∧ p.green_passing_differs = false ∧ p.excluded_unapproved = false ∧ p.not_built_unapproved = false
  ∧ p.green_sum_mismatch = false ∧ p.ported_below_carried = false ∧ p.green_ignored_tests = false

/-
A green node that passes: the green checks give the counts and the approved
records, the equation check gives `computed`, the negative check gives the
signs, and the ignore check gives no counted test under `#[ignore]`.
-/
theorem green_count_facts (n : node_facts.NodeFacts) (c : case_facts.CaseFacts) (computed : Option I64)
    (unstarted : Bool) (hs : n.status = status.Status.Green) (hc : n.cases = some c)
    (hm : n.cases_malformed = false) :
    count_problems.CountProblems.of n computed unstarted ⦃ p => CountClean p →
      GreenFacts c n.carried_cases ∧ (∀ v, c.ported = count.Count.Value v → computed = some v)
      ∧ (∀ v, c.total = count.Count.Value v → 0 ≤ v.val) ∧ n.ignored_counted = 0#u32 ⦄ := by
  obtain ⟨st, triage, cases, carried, malformed, ignored⟩ := n
  simp only at hs hc hm
  subst hs hc hm
  unfold count_problems.CountProblems.of
  simp [CountClean]
  step with green_problems_spec as ⟨g, hg⟩
  step*
  split
  · step*
  · step*
    split
    · step*
    · step*
      intro _ _ _ _ _ hb6 _ _ hni hpd hex hnb hsum hbc hig
      refine ⟨hg ⟨hni, hpd, hex, hnb, hsum, hbc⟩, b6_post hb6, b3_post.mp (by simpa using ‹¬b3 = true›), ?_⟩
      subst i_post
      simp at hig
      scalar_tac

/-- What a green node that passes `_check_counts` must record. -/
def GreenCountsDone (n : node_facts.NodeFacts) (c : case_facts.CaseFacts) (computed : Option I64) : Prop :=
  ∃ total ported excluded notBuilt, c.total = count.Count.Value total
    ∧ c.ported = count.Count.Value ported ∧ c.passing = count.Count.Value ported
    ∧ computed = some ported ∧ 0 ≤ total.val ∧ n.carried_cases.val ≤ ported.val
    ∧ approvedOpt c.excluded = some excluded ∧ approvedOpt c.not_built = some notBuilt
    ∧ total.val = ported.val + excluded.val + notBuilt.val
    ∧ n.ignored_counted = 0#u32

theorem GreenFacts.done {n : node_facts.NodeFacts} {c : case_facts.CaseFacts} {computed : Option I64}
    (hg : GreenFacts c n.carried_cases) (hcomp : ∀ v, c.ported = count.Count.Value v → computed = some v)
    (hneg : ∀ v, c.total = count.Count.Value v → 0 ≤ v.val) (hig : n.ignored_counted = 0#u32) :
    GreenCountsDone n c computed := by
  obtain ⟨hsome, hex, hnb, hall⟩ := hg
  rcases hc : intCounts c with _ | ⟨t, po, pa⟩
  · exact absurd hc hsome
  rcases hexs : approvedOpt c.excluded with _ | ex
  · exact absurd hexs hex
  rcases hnbs : approvedOpt c.not_built with _ | nb
  · exact absurd hnbs hnb
  obtain ⟨hpa, hcar, hsum⟩ := hall t po pa hc
  have hv : c.total = .Value t ∧ c.ported = .Value po ∧ c.passing = .Value pa := by
    unfold intCounts at hc
    split at hc
    · rename_i ht hpo hpas
      simp only [Option.some.injEq, Prod.mk.injEq] at hc
      obtain ⟨rfl, rfl, rfl⟩ := hc
      exact ⟨ht, hpo, hpas⟩
    · simp at hc
  rw [hpa] at hv
  exact ⟨t, po, ex, nb, hv.1, hv.2.1, hv.2.2, hcomp po hv.2.1, hneg t hv.1, hcar, hexs, hnbs,
    hsum ex nb hexs hnbs, hig⟩

/-- A green node passes `_check_counts` and the green check on `#[ignore]` only when ported
equals passing and the ledger equation, every excluded and not_built record is approved, the
total is ported plus those records, ported covers the carried cases, and no counted test is
under `#[ignore]` (#1609). -/
theorem green_counts_clean (n : node_facts.NodeFacts) (c : case_facts.CaseFacts) (computed : Option I64)
    (unstarted : Bool) (hs : n.status = status.Status.Green) (hc : n.cases = some c)
    (hm : n.cases_malformed = false) :
    count_problems.CountProblems.of n computed unstarted ⦃ p => CountClean p → GreenCountsDone n c computed ⦄ :=
  WP.spec_mono (green_count_facts n c computed unstarted hs hc hm)
    (fun _ h hclean => let ⟨hg, hcomp, hneg, hig⟩ := h hclean; hg.done hcomp hneg hig)

@[step]
theorem green_is_clean_spec (g : count_problems.GreenProblems) :
    count_problems.GreenProblems.is_clean g ⦃ b => b = true → GreenClean g ⦄ := by
  unfold count_problems.GreenProblems.is_clean
  split_ifs <;> simp [GreenClean, *]

/- `rollup.count_problems` (#1610): a green node passes only when the green
checks of `_check_counts` report nothing. -/
@[step]
theorem green_counts_clean_spec (n : node_facts.NodeFacts) :
    count_problems.CountProblems.green_counts_clean n ⦃ b => b = true →
      ∀ c, n.status = status.Status.Green → n.cases = some c → GreenFacts c n.carried_cases ⦄ := by
  unfold count_problems.CountProblems.green_counts_clean
  split
  · rename_i hs
    rcases hc : n.cases with _ | c
    · simp only [case_facts.CaseFacts.empty, bind_ok]
      step*
    · simp only
      step with green_problems_spec as ⟨g, hg⟩
      step with green_is_clean_spec as ⟨b, hb⟩
      rename_i hb1 c' _ hc'
      simp only [Option.some.injEq] at hc'
      subst hc'
      exact hg (hb hb1)
  all_goals simp [*]

end ledger_domain
