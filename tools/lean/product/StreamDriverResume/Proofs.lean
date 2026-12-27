/-
Proofs about `fraktor-stream-kernel-domain::interpreter::DriverResumeDecision` (#374) against
the `ActorGraphInterpreter` runtime driver Quint specification:

| Theorem | Quint spec | Quint invariant / action |
|---|---|---|
| `stopped_clears_resume_pending` | `actor_graph_interpreter_driver.qnt` | `stoppedClearsDriverState` |
| `exhausted_budget_with_pending_work_arms_resume` | `actor_graph_interpreter_driver.qnt` | `takeTurn`, `backlogRequiresResume` |
| `positive_budget_preserves_resume_pending` | `actor_graph_interpreter_driver.qnt` | `takeTurn` |
| `no_pending_work_preserves_resume_pending` | `actor_graph_interpreter_driver.qnt` | `takeTurn` |

The `.qnt` file is under `crates/stream/kernel/specs/`.
-/
import StreamDriverResume.Types
import StreamDriverResume.Funs

namespace StreamDriverResume.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

open interpreter.driver_resume_decision

/- Informal: when the actor has stopped, `evaluate` clears `resume_pending` to `false`
regardless of remaining budget, pending work, or prior resume state. -/
theorem stopped_clears_resume_pending
    (current_limit : Std.U32) (has_pending_work was_resume_pending : Bool) :
    (do
      let d ← DriverResumeDecision.evaluate true current_limit has_pending_work was_resume_pending
      DriverResumeDecision.is_resume_pending d) = ok false := by
  unfold DriverResumeDecision.evaluate DriverResumeDecision.is_resume_pending
  simp

/- Informal: when the actor is running, the turn budget is exhausted (`0#u32`), and at least
one active shell still has pending work, `evaluate` arms `resume_pending` to `true`. -/
theorem exhausted_budget_with_pending_work_arms_resume (was_resume_pending : Bool) :
    (do
      let d ← DriverResumeDecision.evaluate false 0#u32 true was_resume_pending
      DriverResumeDecision.is_resume_pending d) = ok true := by
  unfold DriverResumeDecision.evaluate DriverResumeDecision.is_resume_pending
  simp

/- Informal: when the actor is running and still has positive turn budget (`current_limit ≠ 0#u32`),
`evaluate` preserves the prior `was_resume_pending` flag. -/
theorem positive_budget_preserves_resume_pending
    (current_limit : Std.U32) (hpos : current_limit ≠ 0#u32)
    (has_pending_work was_resume_pending : Bool) :
    (do
      let d ← DriverResumeDecision.evaluate false current_limit has_pending_work was_resume_pending
      DriverResumeDecision.is_resume_pending d) = ok was_resume_pending := by
  unfold DriverResumeDecision.evaluate DriverResumeDecision.is_resume_pending
  simp [hpos]

/- Informal: when the actor is running and no active shell has pending work,
`evaluate` preserves the prior `was_resume_pending` flag even if the turn budget hit zero. -/
theorem no_pending_work_preserves_resume_pending
    (current_limit : Std.U32) (was_resume_pending : Bool) :
    (do
      let d ← DriverResumeDecision.evaluate false current_limit false was_resume_pending
      DriverResumeDecision.is_resume_pending d) = ok was_resume_pending := by
  unfold DriverResumeDecision.evaluate DriverResumeDecision.is_resume_pending
  by_cases h : current_limit = 0#u32 <;> simp [h]

/- Informal: a shell has at most one `ResumeShell` of its own on its way, and it has one only while
`resumeScheduled` holds (`ActorGraphInterpreter.scala:804-808,847-862`). So for all eight inputs the
actor takes one out of the short-circuit buffer exactly when the shell is going to run, one is
scheduled, and it is not the event that the actor has just popped. -/
theorem queued_resume_is_removed_iff (has_limit resume_scheduled popped_own : Bool) :
    DriverResumeDecision.must_remove_queued_resume has_limit resume_scheduled popped_own
        = ok true ↔
      (has_limit = true ∧ resume_scheduled = true ∧ popped_own = false) := by
  unfold DriverResumeDecision.must_remove_queued_resume
  cases has_limit <;> cases resume_scheduled <;> cases popped_own <;> simp

/- Informal: the decision is defined for every input, so the actor never fails to decide. -/
theorem queued_resume_decision_is_total (has_limit resume_scheduled popped_own : Bool) :
    ∃ remove, DriverResumeDecision.must_remove_queued_resume has_limit resume_scheduled popped_own
      = ok remove := by
  unfold DriverResumeDecision.must_remove_queued_resume
  cases has_limit <;> cases resume_scheduled <;> cases popped_own <;> simp

end StreamDriverResume.Proofs
