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
    simp_all [pr_readiness_domain.delivery.posted, pr_readiness_domain.delivery.must_repair]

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

private theorem pr_retry_first_delay :
    retry_backoff_domain.clamp_delay 1000#u64 2000#u64 = ok 1000#u64 := by
  unfold retry_backoff_domain.clamp_delay
  have hlt : 1000#u64 < 2000#u64 := by decide
  simp [hlt]

private theorem pr_retry_second_delay :
    retry_backoff_domain.next_step_delay 1000#u64 2000#u64 2#u32 = ok 2000#u64 := by
  unfold retry_backoff_domain.next_step_delay
  rw [pr_retry_first_delay, bind_ok]
  have hnot : ¬ (2#u32 ≤ 1#u32) := by decide
  have hcast : UScalar.cast .U64 2#u32 = 2#u64 := by
    apply UScalar.eq_of_val_eq
    simp [UScalar.cast_val_eq]
  have hdiv : (2000#u64 / 2#u64 : Result U64) = ok 1000#u64 := by
    obtain ⟨q, hq, hval⟩ := UScalar.div_spec (x := 2000#u64) (y := 2#u64) (by decide)
    have hq1000 : q = 1000#u64 := UScalar.eq_of_val_eq (by rw [hval]; decide)
    rw [hq, hq1000]
  have hmul : (1000#u64 * 2#u64 : Result U64) = ok 2000#u64 := by
    have hlt : 1000 * 2 < 18446744073709551616 := by decide
    simp [HMul.hMul, UScalar.mul, UScalar.tryMk, UScalar.tryMkOpt, hlt]
  simp [hnot, lift, hcast, hdiv, hmul, bind_ok]

theorem write_retry_iff (failure : pr_readiness_domain.retry.Failure)
    (attempt : pr_readiness_domain.retry.Attempt) :
    pr_readiness_domain.retry.retry .Write failure attempt ≠ ok none ↔
      failure = .RetryableRefusal ∧ attempt ≠ .Third := by
  cases failure <;> cases attempt <;>
    simp [pr_readiness_domain.retry.retry, pr_retry_first_delay, pr_retry_second_delay, bind_ok]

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
    simp [pr_readiness_domain.retry.retry, pr_retry_first_delay, pr_retry_second_delay, bind_ok]

theorem timed_out_write_needs_observation (attempt : pr_readiness_domain.retry.Attempt)
    (state : Delivery) (clean : state = .Idle ∨ state = .Settled) :
    pr_readiness_domain.retry.retry .Write .TimedOut attempt = ok none ∧
      pr_readiness_domain.delivery.posted state false false = ok Delivery.InFlight := by
  rcases clean with rfl | rfl <;> cases attempt <;> exact ⟨rfl, rfl⟩

/-! CI Success (#1269), the one required check. A run counts when it is fresh (created at or after
the PR last became Ready or its head last changed) and belongs to the PR. Every counted run of a
workflow counts, folded worst first. The three required workflows are combined by `required`, in
which a missing workflow holds success back. -/

theorem stale_run_never_counts (main : Bool) (tag : pr_readiness_domain.ci.Job) (state : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.counts main false tag state = ok pr_readiness_domain.ci.Count.Ignored := by
  cases main <;> cases tag <;> cases state <;> rfl

/-- A Lean Verify or PR readiness tests run counts only through its tag job
for this PR: when that job succeeded, or when the run finished while that job failed, was cancelled
or never finished (#1864). The decision reads no branch and no repository, so a fork PR's tagged
runs count like any PR's. -/
theorem counted_iff_tagged (fresh : Bool) (tag : pr_readiness_domain.ci.Job) (state : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.counts false fresh tag state = ok pr_readiness_domain.ci.Count.Counted ↔
      fresh = true ∧ (tag = .Succeeded ∨ (tag = .Failed ∨ tag = .Running) ∧ state ≠ .Running) := by
  cases fresh <;> cases tag <;> cases state <;> simp [pr_readiness_domain.ci.counts]

/-- A finished run whose tag for this PR was skipped or does not exist (a Draft-time run, another
PR's run, or what is left after this PR's own run was deleted) never stands in for this PR's run. -/
theorem untagged_finished_run_ignored (fresh : Bool) (tag : pr_readiness_domain.ci.Job) (state : pr_readiness_domain.ci.Run)
    (untagged : tag = .Skipped ∨ tag = .Missing) (finished : state ≠ .Running) :
    pr_readiness_domain.ci.counts false fresh tag state = ok pr_readiness_domain.ci.Count.Ignored := by
  cases fresh <;> cases tag <;> cases state <;> simp_all [pr_readiness_domain.ci.counts]

/-- A finished run whose tag job for this PR failed or was cancelled counts as failed or cancelled,
whatever the run itself reports, and so does a cancelled or failed run whose tag job has not
finished. The order in which a cancellation reaches the run and its tag job does not matter
(#1864). -/
theorem broken_tag_counts_as_broken (tag : pr_readiness_domain.ci.Job) (state : pr_readiness_domain.ci.Run)
    (finished : state ≠ .Running)
    (broke : tag = .Failed ∨ tag = .Running ∧ (state = .Failed ∨ state = .Cancelled)) :
    pr_readiness_domain.ci.counts false true tag state = ok pr_readiness_domain.ci.Count.Counted ∧
      (pr_readiness_domain.ci.gate_job state tag = ok pr_readiness_domain.ci.Run.Failed ∨
        pr_readiness_domain.ci.gate_job state tag = ok pr_readiness_domain.ci.Run.Cancelled) := by
  cases tag <;> cases state <;>
    simp_all [pr_readiness_domain.ci.counts, pr_readiness_domain.ci.gate_job, pr_readiness_domain.ci.require, bind_ok]

/-- Such a run fails the decision even next to a green run of the same workflow on the head. -/
theorem broken_tag_beside_green_run_fails (tag : pr_readiness_domain.ci.Job) (state : pr_readiness_domain.ci.Run)
    (broke : tag = .Failed ∨ tag = .Running ∧ (state = .Failed ∨ state = .Cancelled)) :
    (do
      let second ← pr_readiness_domain.ci.gate_job state tag
      let lean ← pr_readiness_domain.ci.merge_run .Succeeded second
      let runs ← pr_readiness_domain.ci.required .Succeeded lean .Succeeded
      let gate ← pr_readiness_domain.ci.gate false runs .Passed
      pr_readiness_domain.ci.verdict gate) = ok Verdict.Failure := by
  cases tag <;> cases state <;>
    simp_all [pr_readiness_domain.ci.gate_job, pr_readiness_domain.ci.require, pr_readiness_domain.ci.merge_run,
      pr_readiness_domain.ci.required, pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken,
      pr_readiness_domain.ci.verdict, bind_ok]

/-- Negative control for the rule before #1864, which ignored every finished run whose tag job did
not succeed. -/
theorem failed_tag_is_not_ignored :
    ¬ ∀ (tag : pr_readiness_domain.ci.Job) (state : pr_readiness_domain.ci.Run),
      tag ≠ .Succeeded → state ≠ .Running →
        pr_readiness_domain.ci.counts false true tag state = ok pr_readiness_domain.ci.Count.Ignored := by
  intro old
  have ignored := old .Failed .Cancelled (by simp) (by simp)
  simp [pr_readiness_domain.ci.counts] at ignored

theorem untagged_running_run_holds (tag : pr_readiness_domain.ci.Job) (waiting : tag ≠ .Succeeded) :
    pr_readiness_domain.ci.counts false true tag .Running = ok pr_readiness_domain.ci.Count.Running := by
  cases tag <;> simp_all [pr_readiness_domain.ci.counts]

theorem second_suite_verdict (lean tests : pr_readiness_domain.ci.Run) (expected : Verdict)
    (scenario : (lean = .Running ∧ tests = .Missing ∧ expected = .Pending) ∨
      (lean = .Missing ∧ tests = .Running ∧ expected = .Pending) ∨
      (lean = .Missing ∧ tests = .Missing ∧ expected = .Success)) :
    (do
      let l ← pr_readiness_domain.ci.merge_run .Succeeded lean
      let t ← pr_readiness_domain.ci.merge_run .Succeeded tests
      let runs ← pr_readiness_domain.ci.required .Succeeded l t
      let gate ← pr_readiness_domain.ci.gate false runs .Passed
      pr_readiness_domain.ci.verdict gate) = ok expected := by
  rcases scenario with ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ | ⟨rfl, rfl, rfl⟩ <;>
    simp [pr_readiness_domain.ci.merge_run, pr_readiness_domain.ci.required, pr_readiness_domain.ci.require, pr_readiness_domain.ci.gate,
      pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished, pr_readiness_domain.ci.verdict, bind_ok]

/-- Folding in another counted run never hides a failed or cancelled one, so a Draft-time run
that GitHub created after the Ready event cannot mask the Ready-time run. -/
theorem late_run_never_masks (a b : pr_readiness_domain.ci.Run)
    (broke : a = .Failed ∨ a = .Cancelled) :
    pr_readiness_domain.ci.merge_run a b = ok a ∨ pr_readiness_domain.ci.merge_run a b = ok b ∧ (b = .Failed ∨ b = .Cancelled) := by
  rcases broke with rfl | rfl <;> cases b <;> simp [pr_readiness_domain.ci.merge_run]

theorem merge_run_success_iff (a b : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.merge_run a b = ok pr_readiness_domain.ci.Run.Succeeded ↔
      (a = .Succeeded ∨ a = .Missing) ∧ (b = .Succeeded ∨ b = .Missing) ∧
        (a = .Succeeded ∨ b = .Succeeded) := by
  cases a <;> cases b <;> simp [pr_readiness_domain.ci.merge_run]

theorem required_success_iff (a b : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.require a b = ok pr_readiness_domain.ci.Run.Succeeded ↔ a = .Succeeded ∧ b = .Succeeded := by
  cases a <;> cases b <;> simp [pr_readiness_domain.ci.require]

theorem gate_ready_iff (draft : Bool) (runs : pr_readiness_domain.ci.Run) (core : pr_readiness_domain.ci.Core) :
    pr_readiness_domain.ci.gate draft runs core = ok pr_readiness_domain.ci.Gate.Ready ↔
      draft = false ∧ runs = .Succeeded ∧ (core = .Passed ∨ core = .DocsOnly) := by
  cases draft <;> cases runs <;> cases core <;>
    simp [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished]

theorem draft_never_success (runs : pr_readiness_domain.ci.Run) (core : pr_readiness_domain.ci.Core) :
    pr_readiness_domain.ci.gate true runs core ≠ ok pr_readiness_domain.ci.Gate.Ready := by
  cases runs <;> cases core <;> simp [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished]

/-- Negative control (a): the Draft-time shape of the core jobs never counts as passed. -/
theorem draft_shaped_core_never_passes (fast : pr_readiness_domain.ci.Job) (draft : Bool) (runs : pr_readiness_domain.ci.Run) :
    (pr_readiness_domain.ci.core .Skipped .Skipped fast .Skipped .Skipped = ok pr_readiness_domain.ci.Core.Draft ∨
        pr_readiness_domain.ci.core .Skipped .Skipped fast .Skipped .Skipped = ok pr_readiness_domain.ci.Core.Failed ∨
        pr_readiness_domain.ci.core .Skipped .Skipped fast .Skipped .Skipped = ok pr_readiness_domain.ci.Core.Pending) ∧
      pr_readiness_domain.ci.gate draft runs .Draft ≠ ok pr_readiness_domain.ci.Gate.Ready := by
  refine ⟨by cases fast <;> simp [pr_readiness_domain.ci.core, pr_readiness_domain.ci.seen, pr_readiness_domain.ci.both, pr_readiness_domain.ci.shape], ?_⟩
  cases draft <;> cases runs <;> simp [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished]

/-- Every mix of `trio`, `fast` and `docs` outcomes in `shape` is classified exactly (#1818):
only all-four build jobs succeeded is `Passed`, only all-four skipped with `docs-check` succeeded
is `DocsOnly`, only `trio` and `docs` skipped is `Draft`, and every other mix is `Skipped`. -/
theorem shape_passed_iff (trio fast docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.shape trio fast docs = ok pr_readiness_domain.ci.Core.Passed ↔
      trio = .Succeeded ∧ fast = .Succeeded := by
  cases trio <;> cases fast <;> cases docs <;> simp [pr_readiness_domain.ci.shape]

theorem shape_docs_only_iff (trio fast docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.shape trio fast docs = ok pr_readiness_domain.ci.Core.DocsOnly ↔
      trio = .Skipped ∧ fast = .Skipped ∧ docs = .Succeeded := by
  cases trio <;> cases fast <;> cases docs <;> simp [pr_readiness_domain.ci.shape]

theorem shape_draft_iff (trio fast docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.shape trio fast docs = ok pr_readiness_domain.ci.Core.Draft ↔
      trio = .Skipped ∧ docs = .Skipped := by
  cases trio <;> cases fast <;> cases docs <;> simp [pr_readiness_domain.ci.shape]

theorem shape_skipped_iff (trio fast docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.shape trio fast docs = ok pr_readiness_domain.ci.Core.Skipped ↔
      ¬ (trio = .Succeeded ∧ fast = .Succeeded) ∧
      ¬ (trio = .Skipped ∧ fast = .Skipped ∧ docs = .Succeeded) ∧
      ¬ (trio = .Skipped ∧ docs = .Skipped) := by
  cases trio <;> cases fast <;> cases docs <;> simp [pr_readiness_domain.ci.shape]

/-- Negative control (b): a queued Ready-time run whose jobs do not exist yet gives pending. -/
theorem queued_ready_run_waits (draft : Bool) :
    pr_readiness_domain.ci.core .Missing .Missing .Missing .Missing .Missing = ok pr_readiness_domain.ci.Core.Pending ∧
      pr_readiness_domain.ci.gate draft .Running .Pending = ok pr_readiness_domain.ci.Gate.Waiting ∧
      pr_readiness_domain.ci.gate draft .Missing .Pending = ok pr_readiness_domain.ci.Gate.Waiting := by
  refine ⟨by simp [pr_readiness_domain.ci.core, pr_readiness_domain.ci.seen, pr_readiness_domain.ci.both, pr_readiness_domain.ci.shape], ?_, ?_⟩ <;>
    cases draft <;> simp [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished]

theorem cancelled_required_run (other : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.require .Cancelled other = ok pr_readiness_domain.ci.Run.Cancelled := by
  simp [pr_readiness_domain.ci.require]

theorem cancelled_run_fails (draft : Bool) (core : pr_readiness_domain.ci.Core) (other : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.gate draft .Cancelled core = ok pr_readiness_domain.ci.Gate.Failed ∧
      pr_readiness_domain.ci.merge_run .Cancelled other = ok pr_readiness_domain.ci.Run.Cancelled := by
  cases draft <;> cases core <;> cases other <;> simp [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.merge_run]

/-- A cancelled run does not leave a head stuck: its failure is not retained once the review read is
clear, a rerun or a push gives pending, and passing Ready-time runs give success. -/
theorem cancelled_run_recovers (blocked : Bool) :
    pr_readiness_domain.ci.gate true .Cancelled .Failed = ok pr_readiness_domain.ci.Gate.Failed ∧
      pr_readiness_domain.decision.retains blocked true = ok false ∧
      pr_readiness_domain.ci.gate true .Running .Pending = ok pr_readiness_domain.ci.Gate.Waiting ∧
      pr_readiness_domain.ci.gate false .Missing .Pending = ok pr_readiness_domain.ci.Gate.Waiting ∧
      pr_readiness_domain.ci.gate false .Succeeded .Passed = ok pr_readiness_domain.ci.Gate.Ready :=
  ⟨(cancelled_run_fails true .Failed .Cancelled).1,
    by cases blocked <;> simp [pr_readiness_domain.decision.retains],
    (queued_ready_run_waits true).2.1,
    (queued_ready_run_waits false).2.2,
    (gate_ready_iff false .Succeeded .Passed).mpr ⟨rfl, rfl, Or.inl rfl⟩⟩

theorem ci_success_iff_ready (gate : pr_readiness_domain.ci.Gate) :
    pr_readiness_domain.ci.verdict gate = ok Verdict.Success ↔ gate = .Ready := by
  cases gate <;> simp [pr_readiness_domain.ci.verdict]

theorem ci_failure_iff_broken (gate : pr_readiness_domain.ci.Gate) :
    pr_readiness_domain.ci.verdict gate = ok Verdict.Failure ↔ gate = .Failed ∨ gate = .Skipped := by
  cases gate <;> simp [pr_readiness_domain.ci.verdict]

/-! Recovery. A pending result keeps a published failure only while the review evidence is
incomplete. A cleared head with no failed or cancelled run and no failed or wrongly skipped core
job publishes pending or success, so it is never stuck at failure. -/

theorem unknown_evidence_keeps_blocker :
    pr_readiness_domain.decision.retains true false = ok true := by
  simp [pr_readiness_domain.decision.retains]

theorem cleared_head_never_stuck_at_failure (blocked draft : Bool) (runs : pr_readiness_domain.ci.Run)
    (core : pr_readiness_domain.ci.Core)
    (ran : runs ≠ .Failed ∧ runs ≠ .Cancelled ∧ core ≠ .Failed ∧ core ≠ .Skipped) :
    pr_readiness_domain.decision.retains blocked true = ok false ∧
      (pr_readiness_domain.ci.gate draft runs core >>= pr_readiness_domain.ci.verdict) ≠ ok Verdict.Failure := by
  obtain ⟨r1, r2, c1, c2⟩ := ran
  refine ⟨by cases blocked <;> simp [pr_readiness_domain.decision.retains], ?_⟩
  cases draft <;> cases runs <;> cases core <;>
    simp_all [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished, pr_readiness_domain.ci.verdict, bind_ok]

/-! Merge group publication. An invalid merge group event publishes nothing, unreadable PR
evidence publishes `error` and fails the run, and a valid event with readable evidence publishes
the review verdict. -/

theorem merge_group_invalid_event_refuses (evidence_read : Bool) :
    pr_readiness_domain.merge_group.decide false evidence_read = ok pr_readiness_domain.merge_group.MergeGroupOutcome.Refuse := by
  cases evidence_read <;> rfl

theorem merge_group_unreadable_evidence_publishes_error :
    pr_readiness_domain.merge_group.decide true false = ok pr_readiness_domain.merge_group.MergeGroupOutcome.PublishError := by
  rfl

theorem merge_group_publish_iff (event_valid evidence_read : Bool) :
    pr_readiness_domain.merge_group.decide event_valid evidence_read = ok pr_readiness_domain.merge_group.MergeGroupOutcome.Publish ↔
      event_valid = true ∧ evidence_read = true := by
  cases event_valid <;> cases evidence_read <;> simp [pr_readiness_domain.merge_group.decide]

theorem merge_group_invalid_event_never_publishes (evidence_read : Bool) :
    pr_readiness_domain.merge_group.decide false evidence_read ≠ ok pr_readiness_domain.merge_group.MergeGroupOutcome.Publish := by
  cases evidence_read <;> simp [pr_readiness_domain.merge_group.decide]

/-! Merge group re-reads. No later run writes the merge group head, so a pending verdict is read
again only while reads remain, a pending verdict on the last read fails the run, an error verdict
fails the run, and success or failure is published. -/

theorem merge_group_read_limit :
    pr_readiness_domain.merge_group.MERGE_GROUP_READS = 4#u32 := by
  unfold pr_readiness_domain.merge_group.MERGE_GROUP_READS
  rfl

theorem merge_group_pending_reads_again (read : Std.U32)
    (h : read < pr_readiness_domain.merge_group.MERGE_GROUP_READS) :
    pr_readiness_domain.merge_group.after_read pr_readiness_domain.verdict.Verdict.Pending read =
      ok pr_readiness_domain.merge_group.MergeGroupRead.ReadAgain := by
  simp only [pr_readiness_domain.merge_group.after_read, h, ↓reduceIte]

theorem merge_group_pending_fails_at_limit (read : Std.U32)
    (h : ¬ read < pr_readiness_domain.merge_group.MERGE_GROUP_READS) :
    pr_readiness_domain.merge_group.after_read pr_readiness_domain.verdict.Verdict.Pending read =
      ok pr_readiness_domain.merge_group.MergeGroupRead.Fail := by
  simp only [pr_readiness_domain.merge_group.after_read, h, ↓reduceIte]

theorem merge_group_error_verdict_fails (read : Std.U32) :
    pr_readiness_domain.merge_group.after_read pr_readiness_domain.verdict.Verdict.Error read =
      ok pr_readiness_domain.merge_group.MergeGroupRead.Fail := by
  simp only [pr_readiness_domain.merge_group.after_read]

theorem merge_group_settled_verdict_publishes (read : Std.U32) (v : pr_readiness_domain.verdict.Verdict)
    (hv : v = pr_readiness_domain.verdict.Verdict.Success ∨ v = pr_readiness_domain.verdict.Verdict.Failure) :
    pr_readiness_domain.merge_group.after_read v read =
      ok pr_readiness_domain.merge_group.MergeGroupRead.Publish := by
  rcases hv with rfl | rfl <;> simp only [pr_readiness_domain.merge_group.after_read]

theorem merge_group_never_reads_again_at_limit (read : Std.U32) (v : pr_readiness_domain.verdict.Verdict)
    (h : ¬ read < pr_readiness_domain.merge_group.MERGE_GROUP_READS) :
    pr_readiness_domain.merge_group.after_read v read ≠
      ok pr_readiness_domain.merge_group.MergeGroupRead.ReadAgain := by
  cases v
  · rw [merge_group_pending_fails_at_limit read h]
    simp
  all_goals simp [pr_readiness_domain.merge_group.after_read]

/-! CI Success on `merge_group` commits (#2082). Only `merge_group` runs from canonical workflow
files count, sharded `merge-group-tests` jobs fold worst-first, each workflow suite requires its
terminal gate job to succeed, and `merge_group_core` accepts only the two-stage `Passed` shape
(`fast-gates`, `merge-group-preflight`, `merge-group-tests` succeeded with `docs-check` skipped)
or `DocsOnly` (`docs-check` succeeded with all three pipeline jobs skipped) — never a Draft shape. -/

theorem merge_group_counts_iff (is_merge_group_event canonical_file : Bool) :
    pr_readiness_domain.ci.merge_group_counts is_merge_group_event canonical_file =
      ok pr_readiness_domain.ci.Count.Counted ↔
      is_merge_group_event = true ∧ canonical_file = true := by
  cases is_merge_group_event <;> cases canonical_file <;>
    simp [pr_readiness_domain.ci.merge_group_counts]

theorem merge_job_succeeded_iff (a b : pr_readiness_domain.ci.Job) :
    pr_readiness_domain.ci.merge_job a b = ok pr_readiness_domain.ci.Job.Succeeded ↔
      a = .Succeeded ∧ b = .Succeeded := by
  cases a <;> cases b <;> simp [pr_readiness_domain.ci.merge_job]

theorem merge_job_failed_iff (a b : pr_readiness_domain.ci.Job) :
    pr_readiness_domain.ci.merge_job a b = ok pr_readiness_domain.ci.Job.Failed ↔
      a = .Failed ∨ b = .Failed := by
  cases a <;> cases b <;> simp [pr_readiness_domain.ci.merge_job]

theorem gate_job_succeeded_iff (state : pr_readiness_domain.ci.Run) (gate_check : pr_readiness_domain.ci.Job) :
    pr_readiness_domain.ci.gate_job state gate_check = ok pr_readiness_domain.ci.Run.Succeeded ↔
      state = .Succeeded ∧ gate_check = .Succeeded := by
  cases state <;> cases gate_check <;>
    simp [pr_readiness_domain.ci.gate_job, pr_readiness_domain.ci.require, bind_ok]

theorem gate_job_skipped_never_succeeds (state : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.gate_job state .Skipped ≠ ok pr_readiness_domain.ci.Run.Succeeded := by
  cases state <;> simp [pr_readiness_domain.ci.gate_job, pr_readiness_domain.ci.require, bind_ok]

theorem merge_group_shape_passed_iff (pipeline docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.merge_group_shape pipeline docs = ok pr_readiness_domain.ci.Core.Passed ↔
      pipeline = .Succeeded ∧ docs = .Skipped := by
  cases pipeline <;> cases docs <;> simp [pr_readiness_domain.ci.merge_group_shape]

theorem merge_group_shape_docs_only_iff (pipeline docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.merge_group_shape pipeline docs = ok pr_readiness_domain.ci.Core.DocsOnly ↔
      pipeline = .Skipped ∧ docs = .Succeeded := by
  cases pipeline <;> cases docs <;> simp [pr_readiness_domain.ci.merge_group_shape]

theorem merge_group_shape_never_draft (pipeline docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.merge_group_shape pipeline docs ≠ ok pr_readiness_domain.ci.Core.Draft := by
  cases pipeline <;> cases docs <;> simp [pr_readiness_domain.ci.merge_group_shape]

theorem merge_group_shape_skipped_iff (pipeline docs : pr_readiness_domain.ci.Seen) :
    pr_readiness_domain.ci.merge_group_shape pipeline docs = ok pr_readiness_domain.ci.Core.Skipped ↔
      ¬ (pipeline = .Succeeded ∧ docs = .Skipped) ∧
      ¬ (pipeline = .Skipped ∧ docs = .Succeeded) := by
  cases pipeline <;> cases docs <;> simp [pr_readiness_domain.ci.merge_group_shape]

theorem merge_group_all_skipped_fails (runs : pr_readiness_domain.ci.Run) :
    pr_readiness_domain.ci.merge_group_core .Skipped .Skipped .Skipped .Skipped =
      ok pr_readiness_domain.ci.Core.Skipped ∧
      pr_readiness_domain.ci.gate false .Succeeded .Skipped = ok pr_readiness_domain.ci.Gate.Skipped ∧
      pr_readiness_domain.ci.gate false runs .Skipped ≠ ok pr_readiness_domain.ci.Gate.Ready := by
  refine ⟨by simp [pr_readiness_domain.ci.merge_group_core, pr_readiness_domain.ci.seen, pr_readiness_domain.ci.both, pr_readiness_domain.ci.merge_group_shape, bind_ok],
    by simp [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished], ?_⟩
  cases runs <;> simp [pr_readiness_domain.ci.gate, pr_readiness_domain.ci.broken, pr_readiness_domain.ci.finished]

theorem merge_group_core_passed_and_docs_only :
    pr_readiness_domain.ci.merge_group_core .Succeeded .Succeeded .Succeeded .Skipped =
      ok pr_readiness_domain.ci.Core.Passed ∧
    pr_readiness_domain.ci.merge_group_core .Skipped .Skipped .Skipped .Succeeded =
      ok pr_readiness_domain.ci.Core.DocsOnly :=
  ⟨by simp [pr_readiness_domain.ci.merge_group_core, pr_readiness_domain.ci.seen, pr_readiness_domain.ci.both, pr_readiness_domain.ci.merge_group_shape, bind_ok],
    by simp [pr_readiness_domain.ci.merge_group_core, pr_readiness_domain.ci.seen, pr_readiness_domain.ci.both, pr_readiness_domain.ci.merge_group_shape, bind_ok]⟩

/-! Mergeability evaluation for PR heads vs synthesized `merge_group` commits (#2085).
On a PR head (`PullRequest`), `Unknown` stays `Recalculating` (`Pending`). On a `merge_group` head
whose conflict-free commit already exists (`MergeGroup`), `Unknown` maps to `Clear` so stale
`pullRequest.mergeable == UNKNOWN` never blocks `PR readiness` or `CI Success`, while `Conflicting`,
unresolved review threads, paginated (`exhausted`) reads, and `Invalid` mergeability values remain
strictly enforced. -/

theorem mergeability_input_recalculating_iff (target : ReviewTarget) (m : Mergeability) :
    pr_readiness_domain.decision.mergeability_input target m = ok Input.Recalculating ↔
      target = .PullRequest ∧ m = .Unknown := by
  cases target <;> cases m <;> simp [pr_readiness_domain.decision.mergeability_input]

theorem merge_group_unknown_clears_without_blockers :
    pr_readiness_domain.decision.review_verdict .MergeGroup .Unknown false false = ok Verdict.Success := by
  simp [pr_readiness_domain.decision.review_verdict, pr_readiness_domain.decision.mergeability_input,
    pr_readiness_domain.decision.decide, bind_ok]

theorem pr_head_unknown_stays_pending (exhausted : Bool) :
    pr_readiness_domain.decision.review_verdict .PullRequest .Unknown false exhausted = ok Verdict.Pending := by
  cases exhausted <;>
    simp [pr_readiness_domain.decision.review_verdict, pr_readiness_domain.decision.mergeability_input,
      pr_readiness_domain.decision.decide, bind_ok]

theorem review_verdict_conflicting_always_fails (target : ReviewTarget) (open_threads exhausted : Bool) :
    pr_readiness_domain.decision.review_verdict target .Conflicting open_threads exhausted = ok Verdict.Failure := by
  cases target <;> cases open_threads <;> cases exhausted <;>
    simp [pr_readiness_domain.decision.review_verdict, pr_readiness_domain.decision.mergeability_input,
      pr_readiness_domain.decision.decide, bind_ok]

theorem review_verdict_open_threads_never_succeeds (target : ReviewTarget) (m : Mergeability) (exhausted : Bool) :
    pr_readiness_domain.decision.review_verdict target m true exhausted ≠ ok Verdict.Success := by
  cases target <;> cases m <;> cases exhausted <;>
    simp [pr_readiness_domain.decision.review_verdict, pr_readiness_domain.decision.mergeability_input,
      pr_readiness_domain.decision.decide, bind_ok]

theorem review_verdict_exhausted_never_succeeds (target : ReviewTarget) (m : Mergeability) (open_threads : Bool) :
    pr_readiness_domain.decision.review_verdict target m open_threads true ≠ ok Verdict.Success := by
  cases target <;> cases m <;> cases open_threads <;>
    simp [pr_readiness_domain.decision.review_verdict, pr_readiness_domain.decision.mergeability_input,
      pr_readiness_domain.decision.decide, bind_ok]

theorem review_verdict_success_iff (target : ReviewTarget) (m : Mergeability) (open_threads exhausted : Bool) :
    pr_readiness_domain.decision.review_verdict target m open_threads exhausted = ok Verdict.Success ↔
      open_threads = false ∧ exhausted = false ∧
        (m = .Mergeable ∨ (target = .MergeGroup ∧ m = .Unknown)) := by
  cases target <;> cases m <;> cases open_threads <;> cases exhausted <;>
    simp [pr_readiness_domain.decision.review_verdict, pr_readiness_domain.decision.mergeability_input,
      pr_readiness_domain.decision.decide, bind_ok]

theorem review_verdict_error_iff_invalid (target : ReviewTarget) (m : Mergeability) (open_threads exhausted : Bool) :
    pr_readiness_domain.decision.review_verdict target m open_threads exhausted = ok Verdict.Error ↔
      m = .Invalid := by
  cases target <;> cases m <;> cases open_threads <;> cases exhausted <;>
    simp [pr_readiness_domain.decision.review_verdict, pr_readiness_domain.decision.mergeability_input,
      pr_readiness_domain.decision.decide, bind_ok]

end PrReadiness
