/-
Concrete nodes for the rule gaps of the ledger tools that #1610 and #1611 closed.
-/
import HeavyQueueGuard
import LedgerDomain.Done
open Aeneas Aeneas.Std Result

namespace ledger_domain
open domain

/-- A green node with no `cases.not_built` field: ported 3, passing 0, total 3. -/
def greenWithoutNotBuilt : node_facts.NodeFacts :=
  ⟨status.Status.Green, none,
    some ⟨count.Count.Value 3#i64, count.Count.Value 3#i64, count.Count.Value 0#i64,
      record_list.RecordList.Missing, record_list.RecordList.Missing, false⟩, 0#u32, false, 0#u32⟩

/-- #1610, closed. Before the fix `rollup.is_done` counted this node as done without
reading its counts; now `green_done_counts` rules it out because passing differs from ported. -/
theorem green_with_mismatched_counts_is_not_done :
    rollup_problems.is_done greenWithoutNotBuilt ⦃ b => b = false ⦄ := by
  apply WP.spec_mono (green_done_counts greenWithoutNotBuilt _ rfl rfl)
  intro b h
  cases b
  · rfl
  · obtain ⟨_, _, _, hall⟩ := h rfl
    exact absurd (hall 3#i64 3#i64 0#i64 rfl).1 (by decide)

/-- #1611, closed. The goal gate (`rollup.py`) and the ledger check
(`ledger_case_fields._approved_names`) read one count of the records that fail
`excluded_approvals.is_valid_case_record`, so they cannot judge a list differently: the
record condition `MixedDone` asks of a list holds exactly when `_approved_count` approves it. -/
theorem record_rules_agree (t : record_tally.RecordTally) :
    (t.invalid = 0#u32 ∧ t.duplicate_names = false) ↔ approvedOpt (.List t) = some t.len := by
  rcases t with ⟨len, invalid, duplicate⟩
  by_cases h : invalid = 0#u32 <;> cases duplicate <;> simp [approvedOpt, h]

/-- The not_built record of `paddedNotBuilt`: one record named `" a"`, which
`is_valid_case_record` rejects for the white space around its name. -/
def paddedRecords : record_tally.RecordTally := ⟨1#u32, 1#u32, false⟩

def paddedCases : case_facts.CaseFacts :=
  ⟨count.Count.Value 1#i64, count.Count.Value 0#i64, count.Count.Value 0#i64,
    record_list.RecordList.Missing, record_list.RecordList.List paddedRecords, false⟩

/-- A green node whose one case is a not_built record named `" a"`. -/
def paddedNotBuilt : node_facts.NodeFacts :=
  ⟨status.Status.Green, none, some paddedCases, 0#u32, false, 0#u32⟩

/-- #1611, closed. Before the fix the ledger check stripped the name and approved this record
while the goal gate rejected it; now both reject it. -/
theorem padded_not_built_name :
    approvedOpt paddedCases.not_built = none
    ∧ rollup_problems.is_done paddedNotBuilt ⦃ b => b = false ⦄ := by
  refine ⟨rfl, ?_⟩
  apply WP.spec_mono (mixed_done paddedNotBuilt paddedCases paddedRecords rfl rfl rfl)
  intro b h
  cases b
  · rfl
  · obtain ⟨⟨_, _, _, _, _, _, _, _, _, _, hi, _⟩, _⟩ := h rfl
    exact absurd hi (by decide)

end ledger_domain
