-- SPDX-License-Identifier: Apache-2.0
import PrReadiness.Funs

open Aeneas Aeneas.Std Result
open pr_readiness_domain.decision pr_readiness_domain.verdict pr_readiness_domain.delivery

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

/-! Writes on one head SHA. A write whose response was lost may land after a later acknowledged
write, so only a reread that shows it, or the next run's own observation, ends the repair. -/

theorem ack_never_settles_lost_write (state : Delivery) (correcting : Bool)
    (lost : state = .InFlight ∨ state = .Overtakable) :
    pr_readiness_domain.delivery.posted state true correcting = ok Delivery.Overtakable := by
  rcases lost with rfl | rfl <;> cases correcting <;> rfl

theorem observed_overwrite_requires_repair (state : Delivery) (acked correcting : Bool)
    (unsettled : pr_readiness_domain.delivery.must_repair state = ok true) :
    (pr_readiness_domain.delivery.posted state acked correcting >>=
      pr_readiness_domain.delivery.must_repair) = ok true := by
  cases state <;> cases acked <;> cases correcting <;>
    simp_all [pr_readiness_domain.delivery.posted, pr_readiness_domain.delivery.must_repair, bind_ok]

theorem blocked_sends_nothing (acked correcting : Bool) :
    pr_readiness_domain.delivery.posted .Blocked acked correcting = ok Delivery.Blocked ∧
      pr_readiness_domain.delivery.may_send .Blocked = ok false := by
  cases acked <;> cases correcting <;> exact ⟨rfl, rfl⟩

theorem failed_correction_blocks (state : Delivery) :
    pr_readiness_domain.delivery.posted state false true = ok Delivery.Blocked := by
  cases state <;> rfl

theorem only_observation_settles_loss (acked correcting : Bool) :
    pr_readiness_domain.delivery.posted .InFlight acked correcting ≠ ok Delivery.Settled ∧
      pr_readiness_domain.delivery.observed .InFlight = ok Delivery.Settled ∧
      pr_readiness_domain.delivery.observed .Overtakable = ok Delivery.Overtakable := by
  cases acked <;> cases correcting <;> simp [pr_readiness_domain.delivery.posted,
    pr_readiness_domain.delivery.observed]

theorem no_repair_iff_settled (state : Delivery) :
    pr_readiness_domain.delivery.must_repair state = ok false ↔ state = .Idle ∨ state = .Settled := by
  cases state <;> simp [pr_readiness_domain.delivery.must_repair]

theorem next_run_may_repair :
    pr_readiness_domain.delivery.may_send .Idle = ok true ∧
      pr_readiness_domain.delivery.must_repair .Idle = ok false := ⟨rfl, rfl⟩

end PrReadiness
