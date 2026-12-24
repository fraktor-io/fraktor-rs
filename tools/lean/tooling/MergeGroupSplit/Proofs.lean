-- SPDX-License-Identifier: Apache-2.0
import MergeGroupSplit.Funs
import MergeGroupSplit.Spec

/-! The decisions of `tools/xtask/check-domain/src/merge_group_split.rs` meet `MergeGroupSplit.Spec`
(#2177). Source: `everySuiteRanOnce` and `brokenSplitRunsNothing` of
`tools/xtask/specs/merge_group_split.qnt`. -/

namespace MergeGroupSplit.Proofs
open Aeneas Aeneas.Std Result check_domain.merge_group_split MergeGroupSplit.Spec

/-- Only a suite that no shard can select is left without one. -/
theorem unsupported_iff (kind : SuiteKind) (pinned low : Bool) :
    place kind pinned low = ok .Unsupported ↔ kind = .Other := by
  cases kind <;> cases pinned <;> cases low <;> simp [place]

/-- A supported suite runs in exactly one shard. -/
theorem runs_in_exactly_one (names : Names) (suite : Suite) (h : supported suite = true) :
    runsIn names .First suite = !runsIn names .Second suite := by
  obtain ⟨owner, target, kind⟩ := suite
  cases kind <;> cases hp : names.pinned target <;> cases hl : names.low target <;>
    simp_all [supported, runsIn, placement, place, Result.match.ok]

/-- An unsupported suite runs in neither, so the check has to stop on it. -/
theorem unsupported_runs_nowhere (names : Names) (shard : Shard) (suite : Suite)
    (h : supported suite = false) : runsIn names shard suite = false := by
  obtain ⟨owner, target, kind⟩ := suite
  cases kind <;> cases shard <;> simp_all [supported, runsIn, placement, place, Result.match.ok]

/-- The suites of both shards add up to all suites, for any workspace. -/
theorem counts_add_up (names : Names) (suites : List Suite)
    (h : ∀ suite ∈ suites, supported suite = true) :
    suites.countP (runsIn names .First) + suites.countP (runsIn names .Second) = suites.length := by
  induction suites with
  | nil => simp
  | cons suite rest ih =>
    have one := runs_in_exactly_one names suite (h suite (by simp))
    have others := ih (fun other member => h other (by simp [member]))
    cases second : runsIn names .Second suite <;> simp [second] at one <;>
      simp [one, second] <;> scalar_tac

/-- Test targets with one name share a shard, whatever their packages are. `--test` selects a name
in every package, so no executable is built for the other shard. -/
theorem one_name_one_shard (names : Names) (a b : Suite) (ha : a.kind = .Test) (hb : b.kind = .Test)
    (same : a.target = b.target) (shard : Shard) : runsIn names shard a = runsIn names shard b := by
  simp [runsIn, placement, ha, hb, same]

/-- A pinned name goes to shard 2 whatever its hash is. -/
theorem pinned_runs_second (low : Bool) : place .Test true low = ok (.Run .Second) := by
  cases low <;> simp [place]

/-- `Complete` means that something was compared and that no difference was found. -/
theorem complete_iff (facts : SplitFacts) : split_verdict facts = ok .Complete ↔ whole facts := by
  obtain ⟨suites, missing, extra, twice, unsupported⟩ := facts
  unfold split_verdict whole
  dsimp only
  repeat' split
  all_goals simp only [ok.injEq, reduceCtorEq, false_iff, true_iff, not_and]
  all_goals scalar_tac

end MergeGroupSplit.Proofs
