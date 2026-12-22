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

end DraftReady
