/-
`rollup.is_done` on the generated model: what a done node must record.
-/
import HeavyQueueGuard
import LedgerDomain.CountSpec
open Aeneas Aeneas.Std Result

namespace ledger_domain
open domain

/-
`is_done` asks the status to count as done, then `RollupProblems.of` (which
dispatches on the status) to report nothing, then the green count rules of
`_check_counts` (#1610), then no ignored counted test on a green node (#1609).
Each claim below follows one branch.
-/

/-- A not_built node is done only when it records every case as a passing not_built record. -/
theorem not_built_done (n : node_facts.NodeFacts) (hs : n.status = status.Status.NotBuilt) :
    rollup_problems.is_done n ⦃ b => b = true → NotBuiltDone n ⦄ := by
  unfold rollup_problems.is_done rollup_problems.RollupProblems.of
  step with counts_as_done_spec as ⟨b0, hb0⟩
  simp only [hb0.mpr (by simp [hs]), ↓reduceIte, hs]
  step with of_not_built_spec as ⟨p, hp⟩
  step with is_empty_spec as ⟨b, hb⟩
  split
  · step with green_counts_clean_spec as ⟨b2⟩
    split
    · unfold node_facts.NodeFacts.ignored_green_tests
      simp only [hs, bind_ok, WP.spec_ok]
      intro _
      exact hp (hb.mp ‹_›)
    · simp
  · simp

/-- A green node that lists not_built records is done only when its counts and records add up
and it has no counted test under `#[ignore]` (#1609). -/
theorem mixed_done (n : node_facts.NodeFacts) (c : case_facts.CaseFacts) (t : record_tally.RecordTally)
    (hs : n.status = status.Status.Green) (hc : n.cases = some c) (hl : c.not_built = .List t) :
    rollup_problems.is_done n ⦃ b => b = true → MixedDone c t ∧ n.ignored_counted = 0#u32 ⦄ := by
  unfold rollup_problems.is_done rollup_problems.RollupProblems.of
  step with counts_as_done_spec as ⟨b0, hb0⟩
  simp only [hb0.mpr (by simp [hs]), ↓reduceIte, hs]
  step with of_mixed_spec n c t hc hl as ⟨p, hp⟩
  step with is_empty_spec as ⟨b, hb⟩
  split
  · step with green_counts_clean_spec as ⟨b2⟩
    split
    · unfold node_facts.NodeFacts.ignored_green_tests
      simp [hs]
      intro hi
      exact ⟨hp (hb.mp ‹_›), hi⟩
    · simp
  · simp

/-- Any green node that is done has no counted test under `#[ignore]` (#1609). -/
theorem green_done_has_no_ignored_tests (n : node_facts.NodeFacts) (hs : n.status = status.Status.Green) :
    rollup_problems.is_done n ⦃ b => b = true → n.ignored_counted = 0#u32 ⦄ := by
  unfold rollup_problems.is_done rollup_problems.RollupProblems.of
  step with counts_as_done_spec as ⟨b0, hb0⟩
  simp only [hb0.mpr (by simp [hs]), ↓reduceIte, hs]
  step with of_mixed_total as ⟨p⟩
  step with is_empty_spec as ⟨b⟩
  split
  · step with green_counts_clean_spec as ⟨b2⟩
    split
    · unfold node_facts.NodeFacts.ignored_green_tests
      simp [hs]
    · simp
  · simp

/-- Any green node that is done meets the count rules of `_check_counts` (#1610): integer
counts, ported equal to passing and above the carried cases, approved records, and the
total equal to ported plus those records. -/
theorem green_done_counts (n : node_facts.NodeFacts) (c : case_facts.CaseFacts)
    (hs : n.status = status.Status.Green) (hc : n.cases = some c) :
    rollup_problems.is_done n ⦃ b => b = true → GreenFacts c n.carried_cases ⦄ := by
  unfold rollup_problems.is_done rollup_problems.RollupProblems.of
  step with counts_as_done_spec as ⟨b0, hb0⟩
  simp only [hb0.mpr (by simp [hs]), ↓reduceIte, hs]
  step with of_mixed_total as ⟨p⟩
  step with is_empty_spec as ⟨b⟩
  split
  · step with green_counts_clean_spec as ⟨b2, hb2⟩
    split
    · step*
    · simp
  · simp

end ledger_domain
