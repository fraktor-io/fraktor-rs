/-
Proofs about `QueueRescue` (`crates/actor/domain/src/executor/queue_rescue.rs`, #3601) against the Spec
translated from `crates/actor/adaptor-tokio/specs/impl/tokio_dispatcher_end_impl.qnt`:

| `.qnt` | theorem |
|---|---|
| `endRuntime` | `the_end_of_the_runtime_retires_exactly`, `the_end_of_the_runtime_changes_nothing_else` |
| `takers`, `retiringKeepsCapacity` | `keeps_capacity_exactly` |
| `lastLeft` | `asks_for_the_thread_exactly`, `leaves_to_others_exactly_when_there_are_some`, `closes_exactly` |
| `droppedOnlyWithoutThreads` | `tasks_are_given_up_only_after_the_thread_was_asked_for` |

Every theorem holds for each stage, for an open and a closed queue, and for all `usize` numbers of
workers and tasks.
-/
import QueueRescue.Funs
import QueueRescue.Spec

namespace QueueRescue.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain QueueRescue.Spec

abbrev Rescue := executor.queue_rescue.QueueRescue
abbrev Decision := executor.queue_leave_decision.QueueLeaveDecision

/-- The stage that a value of the crate stands for. -/
def stageOf : Rescue → Stage
  | .Never => .never
  | .Ready => .ready
  | .Retiring => .retiring
  | .Reserved => .reserved

/-- `leave` ends without a panic and with `decision`. -/
def Leaves (rescue : Rescue) (others : Usize) (closed : Bool) (waiting : Usize)
    (decision : Decision) : Prop :=
  executor.queue_rescue.QueueRescue.leave rescue others closed waiting = ok decision

private theorem none_or_some (n : Usize) :
    ¬ n > 0#usize ∧ n.val = 0 ∨ n > 0#usize ∧ n.val ≠ 0 := by scalar_tac

/- Informal: the end of the runtime moves only `Ready`, and only while the queue is open. -/
theorem the_end_of_the_runtime_retires_exactly (rescue : Rescue) (closed : Bool) :
    ∃ after, executor.queue_rescue.QueueRescue.retire rescue closed = ok after ∧
      (stageOf after = .retiring ↔ Retires (stageOf rescue) (closed = true)) := by
  unfold Retires Unasked
  cases rescue <;> cases closed <;> simp [executor.queue_rescue.QueueRescue.retire, stageOf]

/- Informal: even during retirement all workers can take tasks until the last run ends. -/
theorem keeps_capacity_exactly (rescue : Rescue) (running : Usize) :
    ∃ leave, executor.queue_rescue.QueueRescue.retires_workers rescue running = ok leave ∧
      (leave = false ↔ KeepsCapacity (stageOf rescue) running.val) := by
  cases rescue <;> simp [executor.queue_rescue.QueueRescue.retires_workers, KeepsCapacity, stageOf]

/- Informal: without a retirement the stage stays, so a queue that was rescued counts as rescued. -/
theorem the_end_of_the_runtime_changes_nothing_else (rescue : Rescue) (closed : Bool)
    (hkeeps : ¬ Retires (stageOf rescue) (closed = true)) :
    executor.queue_rescue.QueueRescue.retire rescue closed = ok rescue := by
  unfold Retires Unasked at hkeeps
  cases rescue <;> cases closed <;>
    simp_all [executor.queue_rescue.QueueRescue.retire, stageOf]

theorem is_reserved_exactly_when_the_thread_was_asked_for (rescue : Rescue) :
    ∃ reserved, executor.queue_rescue.QueueRescue.is_reserved rescue = ok reserved ∧
      (reserved = true ↔ stageOf rescue = .reserved) := by
  cases rescue <;> simp [executor.queue_rescue.QueueRescue.is_reserved, stageOf]

theorem leaves_to_others_exactly_when_there_are_some (rescue : Rescue) (others : Usize)
    (closed : Bool) (waiting : Usize) :
    Leaves rescue others closed waiting .LeaveToOthers ↔ others.val ≠ 0 := by
  unfold Leaves executor.queue_rescue.QueueRescue.leave
  cases rescue <;> cases closed <;> rcases none_or_some others with ⟨ho, ho'⟩ | ⟨ho, ho'⟩ <;>
    rcases none_or_some waiting with ⟨hw, _⟩ | ⟨hw, _⟩ <;> simp [ho, ho', hw]

/- Informal: the last worker asks when nobody has asked and the queue is still needed. -/
theorem asks_for_the_thread_exactly (rescue : Rescue) (others : Usize) (closed : Bool)
    (waiting : Usize) :
    Leaves rescue others closed waiting .Rescue ↔
      AsksForThread (stageOf rescue) others.val (closed = true) waiting.val := by
  unfold Leaves executor.queue_rescue.QueueRescue.leave AsksForThread Unasked StillNeeded
  cases rescue <;> cases closed <;> rcases none_or_some others with ⟨ho, ho'⟩ | ⟨ho, ho'⟩ <;>
    rcases none_or_some waiting with ⟨hw, hw'⟩ | ⟨hw, hw'⟩ <;> simp [ho, ho', hw, hw', stageOf]

/- Informal: the third outcome is what is left of the other two. -/
theorem closes_exactly (rescue : Rescue) (others : Usize) (closed : Bool) (waiting : Usize) :
    Leaves rescue others closed waiting .Close ↔
      others.val = 0 ∧
        ¬ (Unasked (stageOf rescue) ∧ StillNeeded (closed = true) waiting.val) := by
  unfold Leaves executor.queue_rescue.QueueRescue.leave Unasked StillNeeded
  cases rescue <;> cases closed <;> rcases none_or_some others with ⟨ho, ho'⟩ | ⟨ho, ho'⟩ <;>
    rcases none_or_some waiting with ⟨hw, hw'⟩ | ⟨hw, hw'⟩ <;> simp [ho, ho', hw, hw', stageOf]

/- Informal: no input makes `leave` fail. -/
theorem leaving_always_decides (rescue : Rescue) (others : Usize) (closed : Bool)
    (waiting : Usize) : ∃ decision, Leaves rescue others closed waiting decision := by
  unfold Leaves executor.queue_rescue.QueueRescue.leave
  cases rescue <;> cases closed <;> rcases none_or_some others with ⟨ho, _⟩ | ⟨ho, _⟩ <;>
    rcases none_or_some waiting with ⟨hw, _⟩ | ⟨hw, _⟩ <;> simp [ho, hw]

/- Informal: a queue that closes with a task in it has asked for the thread before, or belongs to a
pinned executor. -/
theorem tasks_are_given_up_only_after_the_thread_was_asked_for (rescue : Rescue) (others : Usize)
    (closed : Bool) (waiting : Usize) (hcloses : Leaves rescue others closed waiting .Close)
    (hwaiting : waiting.val ≠ 0) :
    stageOf rescue = .reserved ∨ stageOf rescue = .never := by
  have hrest := ((closes_exactly rescue others closed waiting).mp hcloses).2
  have hunasked : ¬ Unasked (stageOf rescue) := fun h => hrest ⟨h, fun _ => hwaiting⟩
  unfold Unasked at hunasked
  cases rescue <;> simp_all [stageOf]

end QueueRescue.Proofs
