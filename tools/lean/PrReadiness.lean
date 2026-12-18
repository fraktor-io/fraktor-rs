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

open pr_readiness_domain.reconcile

theorem fatal_reconcile_fails (scan : Scan) (fatal repair : Bool)
    (h : scan = .Failed ∨ fatal = true) :
    reconcile_outcome scan fatal repair = ok Reconcile.Failure := by
  rcases h with rfl | rfl
  · rfl
  · cases scan <;> rfl

theorem nonfatal_reconcile_never_fails (scan : Scan) (repair : Bool)
    (h : scan ≠ .Failed) :
    reconcile_outcome scan false repair ≠ ok Reconcile.Failure := by
  cases scan <;> cases repair <;> simp_all [reconcile_outcome]

theorem repair_warns (scan : Scan) (repair : Bool) (h : scan ≠ .Failed)
    (pending : scan = .Deferred ∨ repair = true) :
    reconcile_outcome scan false repair = ok Reconcile.Warning := by
  cases scan <;> cases repair <;> simp_all [reconcile_outcome]

theorem clean_reconcile_succeeds :
    reconcile_outcome .Complete false false = ok Reconcile.Success := by rfl

theorem write_refused_iff_non_2xx (status : U16) :
    refused_status status = ok true ↔ ¬ (200#u16 ≤ status ∧ status ≤ 299#u16) := by
  by_cases lower : 200#u16 ≤ status <;> by_cases upper : status ≤ 299#u16 <;>
    simp [refused_status, lower, upper, bind_ok]

theorem retryable_status_iff (status : U16) (secondary : Bool) :
    retryable_status status secondary = ok true ↔
      status = 429#u16 ∨ status = 502#u16 ∨ status = 503#u16 ∨ status = 504#u16 ∨
        (status = 403#u16 ∧ secondary = true) := by
  unfold retryable_status
  repeat' split
  all_goals simp_all

theorem refused_write_outcome (current allObserved : Bool) :
    (check_refusal current allObserved >>= refusal_fatal >>=
      fun fatal => reconcile_outcome .Complete fatal true) =
      ok (if current || !allObserved then Reconcile.Failure else Reconcile.Warning) := by
  cases current <;> cases allObserved <;>
    simp [check_refusal, refusal_fatal, reconcile_outcome, bind_ok]

theorem unverified_refusal_is_fatal :
    refusal_fatal .Unverified = ok true := by simp [refusal_fatal]

/-! Timed-out reads and explicitly refused transient writes have at most three attempts.
A timed-out write stays in flight until a reread or the next run observes it. -/

theorem read_timeout_raised :
    pr_readiness_domain.retry.timeout_ms .Read = ok 12000#u64 ∧
      pr_readiness_domain.retry.timeout_ms .Write = ok 3000#u64 := ⟨rfl, rfl⟩

theorem write_retry_iff (failure : pr_readiness_domain.retry.Failure)
    (attempt : pr_readiness_domain.retry.Attempt) :
    pr_readiness_domain.retry.retry .Write failure attempt ≠ ok none ↔
      failure = .RetryableRefusal ∧ attempt ≠ .Third := by
  cases failure <;> cases attempt <;> simp [pr_readiness_domain.retry.retry]

theorem fatal_never_retried (call : pr_readiness_domain.retry.Call)
    (attempt : pr_readiness_domain.retry.Attempt) :
    pr_readiness_domain.retry.retry call .Fatal attempt = ok none := by
  cases call <;> cases attempt <;> rfl

theorem reported_transient_not_retried (call : pr_readiness_domain.retry.Call)
    (attempt : pr_readiness_domain.retry.Attempt) :
    pr_readiness_domain.retry.retry call .Transient attempt = ok none := by
  cases call <;> cases attempt <;> rfl

theorem third_attempt_is_last (call : pr_readiness_domain.retry.Call)
    (failure : pr_readiness_domain.retry.Failure) :
    pr_readiness_domain.retry.retry call failure .Third = ok none := by
  cases call <;> cases failure <;> rfl

/-- Each retry advances one attempt. The CLI may wait longer to honor Retry-After. -/
theorem retry_schedule (call : pr_readiness_domain.retry.Call)
    (failure : pr_readiness_domain.retry.Failure) (attempt : pr_readiness_domain.retry.Attempt) :
    pr_readiness_domain.retry.retry call failure attempt = ok none ∨
      (attempt = .First ∧
        pr_readiness_domain.retry.retry call failure attempt = ok (some (.Second, 1000#u64))) ∨
      (attempt = .Second ∧
        pr_readiness_domain.retry.retry call failure attempt = ok (some (.Third, 2000#u64))) := by
  cases call <;> cases failure <;> cases attempt <;>
    first
    | exact Or.inl rfl
    | exact Or.inr (Or.inl ⟨rfl, rfl⟩)
    | exact Or.inr (Or.inr ⟨rfl, rfl⟩)

theorem timed_out_write_needs_observation (attempt : pr_readiness_domain.retry.Attempt)
    (state : Delivery) (clean : state = .Idle ∨ state = .Settled) :
    pr_readiness_domain.retry.retry .Write .TimedOut attempt = ok none ∧
      pr_readiness_domain.delivery.posted state false false = ok Delivery.InFlight := by
  rcases clean with rfl | rfl <;> cases attempt <;> exact ⟨rfl, rfl⟩

end PrReadiness
