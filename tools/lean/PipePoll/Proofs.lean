import HeavyQueueGuard
/-
Proofs about `PipePollState::{on_wake, on_poll_start, on_poll_end, on_pending_poll_end, on_run_dropped, on_system_stop}`
(`crates/fraktor-actor-typed-domain/src/context/pipe_poll_state.rs`, #2468), against the
Spec translated from `crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt`:

| `typed_pipe_to_self.qnt`   | theorem                              |
|----------------------------|--------------------------------------|
| `wakeStep`                 | `on_wake_refines`                    |
| `pollStartStep`            | `on_poll_start_refines`              |
| `pollEndStep`              | `on_poll_end_refines`                |
| `onlyIdleSchedulesOnWake`  | `only_idle_schedules_on_wake`        |
| `onlyScheduledRunPolls`    | `only_scheduled_run_polls`           |
| `wakeDuringPollIsKept`     | `wake_during_poll_is_kept`           |
| `doneStaysDone`            | `done_stays_done`                    |
| `runDropStep`              | `on_run_dropped_refines`             |
| `aDroppedRunReleases`      | `a_dropped_run_releases`             |
| `stopStep`                 | `on_system_stop_refines`             |
| `aSystemStopReleases`      | `a_system_stop_releases`             |
| `pendingPollEndStep`       | `on_pending_poll_end_refines`        |
| `aRunReleasesOnlyWhenStoppedDuringItsPoll` | `a_run_releases_only_when_stopped_during_its_poll` |
| all seven, on the Spec     | `spec_satisfies_poller_properties`   |
-/
import PipePoll.Generated
import PipePoll.Spec

namespace PipePoll.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain

abbrev RustState := context.pipe_poll_state.PipePollState

/-- Abstraction from the Rust `PipePollState` to `PipePoll.Spec.State`. -/
def absState : RustState → PipePoll.Spec.State
  | .Idle => .idle
  | .Scheduled => .scheduled
  | .Polling => .polling
  | .Notified => .notified
  | .Done => .done

/-- Abstraction from the Rust `PipePollEnd` to `PipePoll.Spec.PollEnd`. -/
def absEnd : context.pipe_poll_end.PipePollEnd → PipePoll.Spec.PollEnd
  | .Again => .again
  | .Wait => .wait
  | .Release => .release

/-- Abstraction of a transition's result: the state and the flag. -/
def absStep (step : RustState × Bool) : PipePoll.Spec.State × Bool :=
  (absState step.1, step.2)

/- Informal: case split on the five states; each arm of `on_wake` returns the
pair whose abstraction is the arm of `wakeStep` for the abstracted state. -/
theorem on_wake_refines (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_wake state = ok step ∧
      absStep step = PipePoll.Spec.wakeStep (absState state) := by
  cases state <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the five states; only `Scheduled` starts polling. -/
theorem on_poll_start_refines (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_poll_start state = ok step ∧
      absStep step = PipePoll.Spec.pollStartStep (absState state) := by
  cases state <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on `ready` and then on the five states; a ready poll
is done in both, and a pending one follows the same `match` in both. -/
theorem on_poll_end_refines (state : RustState) (ready : Bool) :
    ∃ step, context.pipe_poll_state.PipePollState.on_poll_end state ready = ok step ∧
      absStep step = PipePoll.Spec.pollEndStep (absState state) ready := by
  cases ready <;> cases state <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the five states; only `Scheduled` is dropped to `Done`
and releases the future. -/
theorem on_run_dropped_refines (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_run_dropped state = ok step ∧
      absStep step = PipePoll.Spec.runDropStep (absState state) := by
  cases state <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the five states; only `Scheduled` releases, and it
becomes `Done`. -/
theorem a_dropped_run_releases (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_run_dropped state = ok step ∧
      (step.2 = true ↔ state = .Scheduled) ∧
      (state = .Scheduled → step.1 = .Done) := by
  cases state <;> exact ⟨_, rfl, by simp, by simp⟩

/- Informal: case split on the five states; each arm of `on_system_stop`
returns `Done` with the flag of the arm of `stopStep`. -/
theorem on_system_stop_refines (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_system_stop state = ok step ∧
      absStep step = PipePoll.Spec.stopStep (absState state) := by
  cases state <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the five states; every state stops `Done`, only
`Idle` and `Scheduled` release now, and a pending poll that ends after the
stop leaves the poller `Done`. -/
theorem a_system_stop_releases (state : RustState) :
    (∃ step, context.pipe_poll_state.PipePollState.on_system_stop state = ok step ∧
      step.1 = .Done ∧ (step.2 = true ↔ (state = .Idle ∨ state = .Scheduled))) ∧
      context.pipe_poll_state.PipePollState.on_poll_end .Done false =
        ok (context.pipe_poll_state.PipePollState.Done, false) := by
  refine ⟨?_, rfl⟩
  cases state <;> exact ⟨_, rfl, rfl, by simp⟩

/- Informal: case split on the five states; each arm of `on_pending_poll_end`
returns the pair whose abstraction is the arm of `pendingPollEndStep`. -/
theorem on_pending_poll_end_refines (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_pending_poll_end state = ok step ∧
      (absState step.1, absEnd step.2) = PipePoll.Spec.pendingPollEndStep (absState state) := by
  cases state <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split on the five states; only `Done` releases, a stop of
`Polling` leaves `Done`, and the state moves as `on_poll_end` with `false`. -/
theorem a_run_releases_only_when_stopped_during_its_poll (state : RustState) :
    (∃ step, context.pipe_poll_state.PipePollState.on_pending_poll_end state = ok step ∧
      (step.2 = .Release ↔ state = .Done)) ∧
    (∃ stopped, context.pipe_poll_state.PipePollState.on_system_stop .Polling = ok stopped ∧
      context.pipe_poll_state.PipePollState.on_pending_poll_end stopped.1 =
        ok (context.pipe_poll_state.PipePollState.Done, context.pipe_poll_end.PipePollEnd.Release)) ∧
    (∃ step ended, context.pipe_poll_state.PipePollState.on_pending_poll_end state = ok step ∧
      context.pipe_poll_state.PipePollState.on_poll_end state false = ok ended ∧ step.1 = ended.1) := by
  refine ⟨?_, ⟨_, rfl, rfl⟩, ?_⟩
  · cases state <;> exact ⟨_, rfl, by simp⟩
  · cases state <;> exact ⟨_, _, rfl, rfl, rfl⟩

/- Informal: case split on the five states; only `Idle` returns `true`. -/
theorem only_idle_schedules_on_wake (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_wake state = ok step ∧
      (step.2 = true ↔ state = .Idle) := by
  cases state <;> exact ⟨_, rfl, by simp⟩

/- Informal: case split on the five states; only `Scheduled` returns `true`. -/
theorem only_scheduled_run_polls (state : RustState) :
    ∃ step, context.pipe_poll_state.PipePollState.on_poll_start state = ok step ∧
      (step.2 = true ↔ state = .Scheduled) := by
  cases state <;> exact ⟨_, rfl, by simp⟩

/- Informal: a wake of `Polling` gives `Notified`, and a pending poll that
ends in `Notified` hands another run over and is `Scheduled`. -/
theorem wake_during_poll_is_kept :
    ∃ woken,
      context.pipe_poll_state.PipePollState.on_wake .Polling = ok woken ∧
      context.pipe_poll_state.PipePollState.on_poll_end woken.1 false =
        ok (context.pipe_poll_state.PipePollState.Scheduled, true) :=
  ⟨_, rfl, rfl⟩

/- Informal: `on_wake` and `on_poll_start` of `Done` return `Done` and `false`. -/
theorem done_stays_done :
    context.pipe_poll_state.PipePollState.on_wake .Done =
        ok (context.pipe_poll_state.PipePollState.Done, false) ∧
      context.pipe_poll_state.PipePollState.on_poll_start .Done =
        ok (context.pipe_poll_state.PipePollState.Done, false) :=
  ⟨rfl, rfl⟩

/- Informal: the seven properties hold of the Spec's transitions, by evaluation. -/
theorem spec_satisfies_poller_properties :
    PipePoll.Spec.OnlyIdleSchedulesOnWake PipePoll.Spec.wakeStep ∧
    PipePoll.Spec.OnlyScheduledRunPolls PipePoll.Spec.pollStartStep ∧
    PipePoll.Spec.WakeDuringPollIsKept PipePoll.Spec.wakeStep PipePoll.Spec.pollEndStep ∧
    PipePoll.Spec.DoneStaysDone PipePoll.Spec.wakeStep PipePoll.Spec.pollStartStep ∧
    PipePoll.Spec.ADroppedRunReleases PipePoll.Spec.runDropStep ∧
    PipePoll.Spec.ASystemStopReleases PipePoll.Spec.stopStep PipePoll.Spec.pollEndStep ∧
    PipePoll.Spec.ARunReleasesOnlyWhenStoppedDuringItsPoll PipePoll.Spec.pendingPollEndStep
      PipePoll.Spec.stopStep PipePoll.Spec.pollEndStep := by
  refine ⟨?_, ?_, rfl, ⟨rfl, rfl⟩, ⟨rfl, ?_⟩, ⟨?_, ?_, rfl⟩, ⟨?_, rfl, ?_⟩⟩
  · intro state
    cases state <;> simp [PipePoll.Spec.wakeStep]
  · intro state
    cases state <;> simp [PipePoll.Spec.pollStartStep]
  · intro state
    cases state <;> simp [PipePoll.Spec.runDropStep]
  · intro state
    cases state <;> rfl
  · intro state
    cases state <;> simp [PipePoll.Spec.stopStep]
  · intro state
    cases state <;> simp [PipePoll.Spec.pendingPollEndStep]
  · intro state
    cases state <;> rfl

end PipePoll.Proofs
