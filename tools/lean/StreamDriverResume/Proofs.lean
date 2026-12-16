/-
Proofs about `fraktor-stream-kernel-domain::interpreter::DriverResumeDecision` (#374) against
the `ActorGraphInterpreter` runtime driver Quint specification:

| Theorem | Quint spec | Quint invariant / action |
|---|---|---|
| `stopped_clears_resume_pending` | `actor_graph_interpreter_driver.qnt` | `stoppedClearsDriverState` |
| `exhausted_budget_with_pending_work_arms_resume` | `actor_graph_interpreter_driver.qnt` | `deliverAsyncWake`, `noLostAsyncWake` |
| `positive_budget_preserves_resume_pending` | `actor_graph_interpreter_driver.qnt` | `deliverAsyncWake` |
| `no_pending_work_preserves_resume_pending` | `actor_graph_interpreter_driver.qnt` | `deliverAsyncWake` |

The `.qnt` file is under `crates/fraktor-stream-kernel/specs/`.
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

end StreamDriverResume.Proofs
