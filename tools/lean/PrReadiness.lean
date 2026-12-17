-- SPDX-License-Identifier: Apache-2.0
import PrReadiness.Funs

open Aeneas Aeneas.Std Result
open pr_readiness_domain.decision pr_readiness_domain.verdict

namespace PrReadiness

theorem transient_never_fatal (blocked exhausted : Bool) :
    pr_readiness_domain.decision.decide .Transient blocked exhausted ≠ ok Verdict.Error := by
  cases blocked <;> cases exhausted <;> simp [pr_readiness_domain.decision.decide]

theorem retry_preserves_pending (exhausted : Bool) :
    pr_readiness_domain.decision.decide .Recalculating false exhausted = ok Verdict.Pending := by
  cases exhausted <;> rfl

theorem blocked_unknown_failure (exhausted : Bool) :
    pr_readiness_domain.decision.decide .Recalculating true exhausted = ok Verdict.Failure := by
  cases exhausted <;> rfl

theorem green_requires_evidence (evidence : Input) (blocked exhausted : Bool) :
    pr_readiness_domain.decision.decide evidence blocked exhausted = ok Verdict.Success ↔
      evidence = Input.Clear ∧ blocked = false ∧ exhausted = false := by
  cases evidence <;> cases blocked <;> cases exhausted <;> simp [pr_readiness_domain.decision.decide]

theorem error_iff_fatal (evidence : Input) (blocked exhausted : Bool) :
    pr_readiness_domain.decision.decide evidence blocked exhausted = ok Verdict.Error ↔
      evidence = Input.Fatal := by
  cases evidence <;> cases blocked <;> cases exhausted <;> simp [pr_readiness_domain.decision.decide]

theorem exhausted_clear_pending :
    pr_readiness_domain.decision.decide .Clear false true = ok Verdict.Pending := by rfl

theorem rate_limit_is_transient (denied incomplete : Bool) :
    pr_readiness_domain.decision.classify denied true incomplete = ok Input.Transient := by
  cases denied <;> cases incomplete <;> rfl

theorem partial_is_transient (denied retryable : Bool) :
    pr_readiness_domain.decision.classify denied retryable true = ok Input.Transient := by
  cases denied <;> cases retryable <;> rfl

theorem permission_denied_fatal :
    pr_readiness_domain.decision.classify true false false = ok Input.Fatal := by rfl

end PrReadiness
