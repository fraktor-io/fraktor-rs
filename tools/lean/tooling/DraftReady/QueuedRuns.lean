-- SPDX-License-Identifier: Apache-2.0
import DraftReady.Funs
import RetryBackoff

namespace DraftReady
open Aeneas Aeneas.Std Result draft_ready_domain

/-- The answer for a page, over the natural numbers. The theorems below say what it means. -/
private def pageAnswer (pagesBefore total listed : Nat) (delay : Option U64) :
    queued_page.queued_page_decision.QueuedPageDecision :=
  if 500 < total then .Backpressure
  else if total ≤ pagesBefore * 100 then .Count
  else if listed = 0 then delay.elim .Backpressure .RetryAfter
  else if 100 ≤ listed ∧ (pagesBefore + 1) * 100 < total then .ReadNext
  else .Count

private theorem eq_ok_of_spec {α : Type} {x : Result α} {v : α} (h : x ⦃ r => r = v ⦄) :
    x = ok v := by
  cases x <;> simp_all

private theorem decide_queued_page_eq (pagesBefore : U32) (total listed : U64) (delay : Option U64) :
    queued_page.decide_queued_page pagesBefore total listed delay =
      ok (pageAnswer pagesBefore.val total.val listed.val delay) := by
  have hcast : (UScalar.cast .U64 pagesBefore).val = pagesBefore.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  apply eq_ok_of_spec
  unfold queued_page.decide_queued_page pageAnswer
  simp only [queued_page.MAX_COUNTED_QUEUED_RUNS, queued_page.QUEUED_RUNS_PER_PAGE, lift, bind_ok]
  step*
  all_goals grind

/-- `draft_ready_queued_runs.qnt`, `readPage`: the count of a workflow is given up exactly when its
queue is longer than five full pages, or when a page stays empty although runs are left. No failure
is among the answers. -/
theorem queued_page_backpressure_iff (pagesBefore : U32) (total listed : U64) (delay : Option U64) :
    queued_page.decide_queued_page pagesBefore total listed delay = ok .Backpressure ↔
      500 < total.val ∨ (pagesBefore.val * 100 < total.val ∧ listed.val = 0 ∧ delay = none) := by
  rw [decide_queued_page_eq]
  unfold pageAnswer
  cases delay <;> grind

/-- An empty page is read again exactly while runs are left behind it and a wait is planned. -/
theorem queued_page_retry_iff (pagesBefore : U32) (total listed wait : U64) (delay : Option U64) :
    queued_page.decide_queued_page pagesBefore total listed delay = ok (.RetryAfter wait) ↔
      total.val ≤ 500 ∧ pagesBefore.val * 100 < total.val ∧ listed.val = 0 ∧ delay = some wait := by
  rw [decide_queued_page_eq]
  unfold pageAnswer
  cases delay <;> grind

/-- The next page is read exactly after a full page that does not reach the end of the queue. -/
theorem queued_page_read_next_iff (pagesBefore : U32) (total listed : U64) (delay : Option U64) :
    queued_page.decide_queued_page pagesBefore total listed delay = ok .ReadNext ↔
      total.val ≤ 500 ∧ 100 ≤ listed.val ∧ (pagesBefore.val + 1) * 100 < total.val := by
  rw [decide_queued_page_eq]
  unfold pageAnswer
  cases delay <;> grind

/-- The poll of a workflow ends: no answer asks for a sixth page. -/
theorem queued_page_read_next_stays_bounded (pagesBefore : U32) (total listed : U64)
    (delay : Option U64)
    (h : queued_page.decide_queued_page pagesBefore total listed delay = ok .ReadNext) :
    pagesBefore.val + 1 < 5 := by
  have := (queued_page_read_next_iff pagesBefore total listed delay).mp h
  scalar_tac

/-- A page ends the count exactly when it lists runs up to the end of the queue, when it is short,
or when the queue shrank to the pages that were counted before. -/
theorem queued_page_count_iff (pagesBefore : U32) (total listed : U64) (delay : Option U64) :
    queued_page.decide_queued_page pagesBefore total listed delay = ok .Count ↔
      total.val ≤ 500 ∧ (total.val ≤ pagesBefore.val * 100 ∨
        (0 < listed.val ∧ (listed.val < 100 ∨ total.val ≤ (pagesBefore.val + 1) * 100))) := by
  rw [decide_queued_page_eq]
  unfold pageAnswer
  cases delay <;> grind

/-- Every page gets an answer: neither the product nor the difference leaves its type. -/
theorem queued_page_is_total (pagesBefore : U32) (total listed : U64) (delay : Option U64) :
    ∃ verdict, queued_page.decide_queued_page pagesBefore total listed delay = ok verdict :=
  ⟨_, decide_queued_page_eq pagesBefore total listed delay⟩

/-- Once the last attempt is spent, an empty page with runs left holds promotions, whatever the
schedule and the page. -/
theorem inconsistent_queued_page_at_attempt_cap_holds (schedule : retry_backoff_domain.BackoffSchedule)
    (pagesBefore : U32) (total : U64) (hleft : pagesBefore.val * 100 < total.val)
    (hpos : 0 < schedule.policy.max_attempts.val)
    (hcap : schedule.policy.max_attempts.val ≤ 1 ∨
      schedule.policy.max_attempts.val - 1 ≤ schedule.attempt_index.val) :
    (do
      let (delay, _) ← schedule.next_delay_ms none
      queued_page.decide_queued_page pagesBefore total 0#u64 delay)
        ⦃ verdict => verdict = .Backpressure ⦄ := by
  unfold retry_backoff_domain.BackoffSchedule.next_delay_ms
  step with retry_backoff_domain.plan_step_wait_stops_at_attempt_cap as ⟨delay, hdelay⟩
  have h := (queued_page_backpressure_iff pagesBefore total 0#u64 none).mpr
    (Or.inr ⟨hleft, rfl, rfl⟩)
  simp [hdelay, h, WP.spec_ok]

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

private theorem exists_ok_of_spec {α : Type} {x : Result α} {P : α → Prop} (h : x ⦃ r => P r ⦄) :
    ∃ r, x = ok r ∧ P r := by
  cases x <;> simp_all

/-- Exact specification of `finish_workflow_queued_runs` over the natural numbers. -/
private def finishWorkflowSpec (pagesBefore total seen waiting : Nat) : Option Nat :=
  let accounted := if pagesBefore = 0 then seen else waiting
  let sum := waiting + (total - accounted)
  if sum ≤ U32.max then some sum else none

private theorem finish_workflow_queued_runs_spec (pagesBefore : U32) (total seen : U64)
    (waiting : U32) :
    queued_page.finish_workflow_queued_runs pagesBefore total seen waiting ⦃ res =>
      res.map (·.val) = finishWorkflowSpec pagesBefore.val total.val seen.val waiting.val ⦄ := by
  have hmax : (UScalar.cast .U64 core.num.U32.MAX).val = U32.max := by
    rw [UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide), U32.max_eq]
    rfl
  have hw : (UScalar.cast .U64 waiting).val = waiting.val :=
    UScalar.cast_val_mod_pow_greater_numBits_eq _ _ (by decide)
  unfold queued_page.finish_workflow_queued_runs finishWorkflowSpec
  simp only [lift, bind_ok]
  split <;> simp only [bind_ok] <;> split <;> try simp only [bind_ok]
  all_goals step*
  all_goals simp only [Option.map_some, Option.map_none, UScalar.cast_val_eq, UScalarTy.numBits]
  all_goals grind

/-- `draft_ready_queued_runs.qnt`, `finishWorkflow`: on a single page (`pagesBefore = 0`), every
listed run came from one response, so `seen` offsets `total` and any remaining gap counts as
waiting (or returns `none` on `U32` overflow). -/
theorem finish_workflow_queued_runs_single_page (total seen : U64) (waiting : U32) :
    queued_page.finish_workflow_queued_runs 0#u32 total seen waiting ⦃ res =>
      res.map (·.val) =
        if waiting.val + (total.val - seen.val) ≤ U32.max then
          some (waiting.val + (total.val - seen.val))
        else none ⦄ := by
  simpa [finishWorkflowSpec] using finish_workflow_queued_runs_spec 0#u32 total seen waiting

/-- `draft_ready_queued_runs.qnt`, `finishWorkflow`: once pagination spans multiple pages
(`0 < pagesBefore`), departed non-waiting runs listed on earlier pages can never offset `total`, so
the result equals `max waiting total` (whenever `total ≤ U32.max`) regardless of `seen`. -/
theorem finish_workflow_queued_runs_multi_page (pagesBefore : U32) (total seen : U64)
    (waiting : U32) (hmulti : 0 < pagesBefore.val) :
    queued_page.finish_workflow_queued_runs pagesBefore total seen waiting ⦃ res =>
      res.map (·.val) =
        if total.val ≤ U32.max then some (max waiting.val total.val) else none ⦄ := by
  obtain ⟨res, hcall, hres⟩ :=
    exists_ok_of_spec (finish_workflow_queued_runs_spec pagesBefore total seen waiting)
  have hbound : waiting.val ≤ U32.max := by scalar_tac
  rw [hcall, WP.spec_ok, hres]
  unfold finishWorkflowSpec
  grind

/-- Across multiple pages, any non-overflowing workflow count is bounded below by both `total` and
`waiting`, proving departed merge-group runs cannot hide queued pull-request work. -/
theorem finish_workflow_queued_runs_multi_page_never_undercounts (pagesBefore : U32)
    (total seen : U64) (waiting count : U32) (hmulti : 0 < pagesBefore.val)
    (hok : queued_page.finish_workflow_queued_runs pagesBefore total seen waiting =
      ok (some count)) :
    total.val ≤ count.val ∧ waiting.val ≤ count.val := by
  have h := finish_workflow_queued_runs_multi_page pagesBefore total seen waiting hmulti
  rw [hok, WP.spec_ok] at h
  grind

/-- `finish_workflow_queued_runs` terminates without error on the entire input domain. -/
theorem finish_workflow_queued_runs_is_total (pagesBefore : U32) (total seen : U64)
    (waiting : U32) :
    ∃ res, queued_page.finish_workflow_queued_runs pagesBefore total seen waiting = ok res := by
  obtain ⟨res, hcall, _⟩ :=
    exists_ok_of_spec (finish_workflow_queued_runs_spec pagesBefore total seen waiting)
  exact ⟨res, hcall⟩

end DraftReady
