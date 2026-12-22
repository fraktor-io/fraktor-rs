-- SPDX-License-Identifier: Apache-2.0
-- Translates `safe` of tools/xtask/specs/quint_tool_runs.qnt.
import QuintToolRuns.Funs

open Aeneas Aeneas.Std Result
namespace quint_tool_runs_domain

/-- `nothingIsLeftOut` and `onlySelectedOnPullRequest`: a spec is left out exactly when a pull
    request changes neither it nor the runner. -/
theorem left_out_iff (pull_request runner_changed selected : Bool) :
    is_checked pull_request runner_changed selected = ok false ↔
      pull_request = true ∧ runner_changed = false ∧ selected = false := by
  cases pull_request <;> cases runner_changed <;> cases selected <;> simp [is_checked]

/-- `passedMeansAllRan`: a spec passes exactly when quint read it, it defines a run, and quint
    executed every run without a failure. -/
theorem passed_iff (runs : SpecRuns) :
    verdict runs = ok Verdict.Passed ↔
      runs.readable = true ∧ runs.defines_run = true ∧ runs.all_ran = true ∧
      runs.none_failed = true := by
  cases runs with
  | mk readable defines_run all_ran none_failed =>
    cases readable <;> cases defines_run <;> cases all_ran <;> cases none_failed <;> simp [verdict]

/-- A run that quint left out is reported as such, whether or not another run failed. -/
theorem unexecuted_before_failed (none_failed : Bool) :
    verdict ⟨true, true, false, none_failed⟩ = ok Verdict.NotExecuted := rfl

end quint_tool_runs_domain
