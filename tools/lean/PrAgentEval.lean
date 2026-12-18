-- SPDX-License-Identifier: Apache-2.0
import PrAgentEval.Funs

namespace PrAgentEval
open Aeneas Aeneas.Std Result pr_agent_eval_domain

/-! The bar of #1118 for making PR-Agent output blocking again, and the adoption rule for arms. -/

theorem blocking_iff (labelled decided precision wilson perPr patternFree : Bool) :
    verdict labelled decided precision wilson perPr patternFree = ok Verdict.Blocking ↔
      labelled = true ∧ decided = true ∧ precision = true ∧ wilson = true ∧ perPr = true ∧
        patternFree = true := by
  cases labelled <;> cases decided <;> cases precision <;> cases wilson <;> cases perPr <;>
    cases patternFree <;> simp [verdict]

theorem unlabelled_rejected_first (decided precision wilson perPr patternFree : Bool) :
    verdict false decided precision wilson perPr patternFree =
      ok (Verdict.Rejected Reason.Unlabelled) := by
  simp [verdict]

theorem precision_before_wilson (wilson perPr patternFree : Bool) :
    verdict true true false wilson perPr patternFree =
      ok (Verdict.Rejected Reason.PrecisionBelowHalf) := by
  simp [verdict]

theorem precision_iff (valid falseFindings : Std.U32) :
    at_least_half valid falseFindings = ok true ↔ falseFindings.val ≤ valid.val := by
  simp [at_least_half] <;> scalar_tac

theorem per_pr_iff (nonValid slots : Std.U32) :
    per_pr_within nonValid slots = ok true ↔ nonValid.val ≤ slots.val := by
  simp [per_pr_within] <;> scalar_tac

theorem overlaps_self (a : LineRange) (h : a.first.val ≤ a.last.val) : overlaps a a = ok true := by
  simp [overlaps] <;> scalar_tac

theorem adopt_requires_recurrence (a0 arm : Runs) : adopt a0 arm false = ok false := by
  simp [adopt]

end PrAgentEval
