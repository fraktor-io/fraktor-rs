-- SPDX-License-Identifier: Apache-2.0
import DraftReady.Funs
import RetryBackoff

namespace DraftReady
open Aeneas Aeneas.Std Result draft_ready_domain

theorem inconsistent_queued_page_never_counts (total : U64) (delay : Option U64)
    (hnonzero : total ≠ 0#u64) :
    queued_page.decide_queued_page total true delay ≠ ok .Count := by
  by_cases hlarge : total > 100#u64
  · simp [queued_page.decide_queued_page, hlarge]
  · cases delay <;> simp [queued_page.decide_queued_page, hlarge, hnonzero]

theorem inconsistent_queued_page_without_wait_stops (total : U64) (hnonzero : total ≠ 0#u64) :
    queued_page.decide_queued_page total true none = ok .Stop := by
  by_cases hlarge : total > 100#u64 <;> simp [queued_page.decide_queued_page, hlarge, hnonzero]

theorem inconsistent_queued_page_at_attempt_cap_stops (schedule : retry_backoff_domain.BackoffSchedule)
    (total : U64) (hnonzero : total ≠ 0#u64) (hpos : 0 < schedule.policy.max_attempts.val)
    (hcap : schedule.policy.max_attempts.val ≤ 1 ∨
      schedule.policy.max_attempts.val - 1 ≤ schedule.attempt_index.val) :
    (do
      let (delay, _) ← schedule.next_delay_ms none
      queued_page.decide_queued_page total true delay) ⦃ verdict => verdict = .Stop ⦄ := by
  unfold retry_backoff_domain.BackoffSchedule.next_delay_ms
  step with retry_backoff_domain.plan_step_wait_stops_at_attempt_cap as ⟨delay, hdelay⟩
  simp [hdelay, inconsistent_queued_page_without_wait_stops total hnonzero, WP.spec_ok]

/-- A merge group waits for runners of its own, so it never counts against the PR runners. -/
theorem merge_group_never_waits_for_pr_runners (heavy : Bool) :
    queued_run.waits_for_pr_runners heavy .MergeGroup = ok false := rfl

/-- Every other event, a missing or unknown one included, counts exactly for a heavy workflow. -/
theorem other_event_waits_iff_heavy (heavy : Bool) :
    queued_run.waits_for_pr_runners heavy .Other = ok heavy := rfl

/-- Few free PR runners defer regular promotion even when no queued run counts. This is what sees a
merge group that waits for a PR runner. -/
theorem few_free_runners_congest_without_queued_runs (minFree free maxQueued : U32)
    (h : free ≤ minFree) :
    admission.is_resource_congested
      { backpressure := .Max maxQueued, queued_heavy_runs := 0#u32,
        headroom := .MinFree minFree, free_pr_runners := free } = ok true := by
  simp [admission.is_resource_congested, admission.is_backpressured,
    admission.is_runner_congested, h]

/-- An unreadable count of the PR runners defers regular promotion as before. -/
theorem unreadable_runners_congest_without_queued_runs (free maxQueued : U32) :
    admission.is_resource_congested
      { backpressure := .Max maxQueued, queued_heavy_runs := 0#u32,
        headroom := .Unavailable, free_pr_runners := free } = ok true := by
  simp [admission.is_resource_congested, admission.is_backpressured,
    admission.is_runner_congested]

end DraftReady
