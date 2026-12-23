-- SPDX-License-Identifier: Apache-2.0
import NonXtaskReport.Funs

open Aeneas Aeneas.Std Result
namespace xtask_domain

open script_report

-- The successful Result bind simplifies to the exit code for the selected verdict.
theorem clean_inventory_succeeds :
    (do
      let verdict ← outcome true false
      exit_code verdict) = ok 0#u8 := by
  simp [outcome, exit_code]

theorem warnings_succeed :
    outcome true true = ok Outcome.Warnings ∧ exit_code Outcome.Warnings = ok 0#u8 := ⟨rfl, rfl⟩

-- The model's missing-blob and missing-subtree actions retain the analysis
-- failure even when the reader can establish warnings.
theorem incomplete_inventory_fails (findings : Bool) :
    outcome false findings = ok Outcome.AnalysisFailed ∧
      (do
        let verdict ← outcome false findings
        exit_code verdict) = ok 2#u8 := by
  refine ⟨rfl, ?_⟩
  simp [outcome, exit_code]

theorem python_suffix_handles_case :
    script_source.python_suffix 46#u8 112#u8 121#u8 = ok true ∧
    script_source.python_suffix 46#u8 112#u8 89#u8 = ok true ∧
    script_source.python_suffix 46#u8 80#u8 121#u8 = ok true ∧
    script_source.python_suffix 46#u8 80#u8 89#u8 = ok true := by
  have bind_true (letter : Result Bool) (finish : Bool → Result Bool)
      (hLetter : letter = ok true) (hFinish : finish true = ok true) :
      (do
        let accepted ← letter
        finish accepted) = ok true := by
    rw [hLetter]
    exact (bind_tc_ok true finish).trans hFinish
  refine ⟨?_, ?_, ?_, ?_⟩
  all_goals
    simp [script_source.python_suffix]
    apply bind_true
    · rfl
    · simp
      rfl

theorem python_suffix_requires_dot (dot : U8) (h : dot ≠ 46#u8) (p y : U8) :
    script_source.python_suffix dot p y = ok false := by
  simp [script_source.python_suffix, h]

theorem indirect_entries_are_not_regular :
    script_source.FileMode.is_regular script_source.FileMode.Symlink = ok false ∧
    script_source.FileMode.is_regular script_source.FileMode.Gitlink = ok false := ⟨rfl, rfl⟩

end xtask_domain
