-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

open Aeneas Aeneas.Std Result
namespace workflows_domain

private theorem job_with_continue_on_error_loop_spec {JobId : Type} (jobs : Slice (JobId × Bool))
    (index : Usize) :
    job_with_continue_on_error_loop jobs index
      ⦃ r => r = (jobs.val.drop index.val).findSome? (fun job => if job.2 then some job.1 else none) ⦄ := by
  unfold job_with_continue_on_error_loop
  dsimp only
  split
  · have inBounds : index.val < jobs.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds, List.findSome?_cons]
    step as ⟨jobId, hasKey, hentry⟩
    rw [← hentry]
    cases hasKey
    · simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨next, hnext⟩
      simpa [hnext] using job_with_continue_on_error_loop_spec jobs next
    · simp [WP.spec_ok]
  · have exhausted : jobs.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by jobs.length - index.val
decreasing_by scalar_decr_tac

/-- The scan accepts exactly when no job mapping contains the key. -/
theorem no_job_continue_on_error_iff {JobId : Type} (jobs : Slice (JobId × Bool)) :
    job_with_continue_on_error jobs ⦃ r => r = none ↔ ∀ job ∈ jobs.val, job.2 = false ⦄ := by
  unfold job_with_continue_on_error
  apply WP.spec_mono (job_with_continue_on_error_loop_spec jobs 0#usize)
  intro result hr
  simp [hr]

end workflows_domain
