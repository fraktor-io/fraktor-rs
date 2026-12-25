/-
Proofs about `RunPhase::{on_wake, on_poll_begins, on_poll_pends, on_turn_lost, on_release}`
(`crates/actor/kernel-domain/src/pattern/detached/run_phase.rs`, #2684), against
`DetachedRunPhase.Spec` translated from `crates/actor/kernel/specs/impl/detached_future_impl.qnt`:

| Spec property / step       | theorem                              |
|----------------------------|--------------------------------------|
| `wakeStep`                 | `on_wake_refines`                    |
| `pollBeginsStep`           | `on_poll_begins_refines`             |
| `pollPendsStep`            | `on_poll_pends_refines`              |
| `turnLostStep`             | `on_turn_lost_refines`               |
| `releaseStep`              | `on_release_refines`                 |
| `OnlyWaitingHandsOverOnWake` | `only_waiting_hands_over_on_wake`  |
| `OnlyScheduledBeginsPoll`  | `only_scheduled_begins_poll`         |
| `WakeDuringPollIsKept`     | `wake_during_poll_is_kept`           |
| `EndedStaysEnded`          | `ended_stays_ended`                  |
| `LostTurnReenablesWake`    | `lost_turn_reenables_wake`           |
| `ReleaseDropsOnce`         | `release_drops_once`                 |
| all six, on the Spec       | `spec_satisfies_phase_properties`    |
-/
import DetachedRunPhase.Generated
import DetachedRunPhase.Spec

namespace DetachedRunPhase.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustPhase := pattern.detached.run_phase.RunPhase
abbrev RustEnd := pattern.detached.poll_end.PollEnd

/-- Abstraction from Rust `RunPhase` to `DetachedRunPhase.Spec.Phase`. -/
def absPhase : RustPhase → DetachedRunPhase.Spec.Phase
  | .Waiting => .waiting
  | .Scheduled => .scheduled
  | .Polling => .polling
  | .Woken => .woken
  | .Ended => .ended

/-- Abstraction from Rust `PollEnd` to `DetachedRunPhase.Spec.PollEnd`. -/
def absEnd : RustEnd → DetachedRunPhase.Spec.PollEnd
  | .Again => .again
  | .Wait => .wait
  | .Release => .release

/-- Abstraction of a `(RunPhase, Bool)` transition result. -/
def absFlagStep (step : RustPhase × Bool) : DetachedRunPhase.Spec.Phase × Bool :=
  (absPhase step.1, step.2)

/- Informal: case split over all five phases; `on_wake` matches `wakeStep`. -/
theorem on_wake_refines (phase : RustPhase) :
    ∃ step, pattern.detached.run_phase.RunPhase.on_wake phase = ok step ∧
      absFlagStep step = DetachedRunPhase.Spec.wakeStep (absPhase phase) := by
  cases phase <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split over all five phases; `on_poll_begins` matches `pollBeginsStep`. -/
theorem on_poll_begins_refines (phase : RustPhase) :
    ∃ step, pattern.detached.run_phase.RunPhase.on_poll_begins phase = ok step ∧
      absFlagStep step = DetachedRunPhase.Spec.pollBeginsStep (absPhase phase) := by
  cases phase <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split over all five phases; `on_poll_pends` matches `pollPendsStep`. -/
theorem on_poll_pends_refines (phase : RustPhase) :
    ∃ step, pattern.detached.run_phase.RunPhase.on_poll_pends phase = ok step ∧
      (absPhase step.1, absEnd step.2) = DetachedRunPhase.Spec.pollPendsStep (absPhase phase) := by
  cases phase <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split over all five phases; `on_turn_lost` matches `turnLostStep`. -/
theorem on_turn_lost_refines (phase : RustPhase) :
    ∃ next, pattern.detached.run_phase.RunPhase.on_turn_lost phase = ok next ∧
      absPhase next = DetachedRunPhase.Spec.turnLostStep (absPhase phase) := by
  cases phase <;> exact ⟨_, rfl, rfl⟩

/- Informal: case split over all five phases; `on_release` matches `releaseStep`. -/
theorem on_release_refines (phase : RustPhase) :
    ∃ step, pattern.detached.run_phase.RunPhase.on_release phase = ok step ∧
      absFlagStep step = DetachedRunPhase.Spec.releaseStep (absPhase phase) := by
  cases phase <;> exact ⟨_, rfl, rfl⟩

/- Informal: only `Waiting` returns `true` on `on_wake`. -/
theorem only_waiting_hands_over_on_wake (phase : RustPhase) :
    ∃ step, pattern.detached.run_phase.RunPhase.on_wake phase = ok step ∧
      (step.2 = true ↔ phase = .Waiting) := by
  cases phase <;> exact ⟨_, rfl, by simp⟩

/- Informal: only `Scheduled` returns `true` on `on_poll_begins`. -/
theorem only_scheduled_begins_poll (phase : RustPhase) :
    ∃ step, pattern.detached.run_phase.RunPhase.on_poll_begins phase = ok step ∧
      (step.2 = true ↔ phase = .Scheduled) := by
  cases phase <;> exact ⟨_, rfl, by simp⟩

/- Informal: waking during `Polling` yields `Woken`, whose `on_poll_pends` returns `(Scheduled, Again)`. -/
theorem wake_during_poll_is_kept :
    ∃ woken,
      pattern.detached.run_phase.RunPhase.on_wake .Polling = ok woken ∧
      pattern.detached.run_phase.RunPhase.on_poll_pends woken.1 =
        ok (pattern.detached.run_phase.RunPhase.Scheduled, pattern.detached.poll_end.PollEnd.Again) :=
  ⟨_, rfl, rfl⟩

/- Informal: `Ended` is absorbing under `on_wake`, `on_poll_begins`, and `on_turn_lost`. -/
theorem ended_stays_ended :
    pattern.detached.run_phase.RunPhase.on_wake .Ended =
        ok (pattern.detached.run_phase.RunPhase.Ended, false) ∧
      pattern.detached.run_phase.RunPhase.on_poll_begins .Ended =
        ok (pattern.detached.run_phase.RunPhase.Ended, false) ∧
      pattern.detached.run_phase.RunPhase.on_turn_lost .Ended =
        ok pattern.detached.run_phase.RunPhase.Ended :=
  ⟨rfl, rfl, rfl⟩

/- Informal: `on_turn_lost` maps `Scheduled` back to `Waiting` (so a wake hands over again) and fixes all other phases. -/
theorem lost_turn_reenables_wake (phase : RustPhase) :
    (∃ lost, pattern.detached.run_phase.RunPhase.on_turn_lost .Scheduled = ok lost ∧
      pattern.detached.run_phase.RunPhase.on_wake lost =
        ok (pattern.detached.run_phase.RunPhase.Scheduled, true)) ∧
    (phase ≠ .Scheduled → pattern.detached.run_phase.RunPhase.on_turn_lost phase = ok phase) := by
  refine ⟨⟨_, rfl, rfl⟩, ?_⟩
  cases phase <;> intro h <;> first | exact absurd rfl h | rfl

/- Informal: `on_release` always transitions to `Ended`, releases immediately iff `Waiting` or `Scheduled`,
and releases on `on_poll_pends` iff `Ended` (which release during `Polling` or `Woken` produces). -/
theorem release_drops_once (phase : RustPhase) :
    (∃ step, pattern.detached.run_phase.RunPhase.on_release phase = ok step ∧
      step.1 = .Ended ∧ (step.2 = true ↔ (phase = .Waiting ∨ phase = .Scheduled))) ∧
    (∃ step, pattern.detached.run_phase.RunPhase.on_poll_pends phase = ok step ∧
      (step.2 = .Release ↔ phase = .Ended)) ∧
    (∃ rel, pattern.detached.run_phase.RunPhase.on_release .Polling = ok rel ∧
      pattern.detached.run_phase.RunPhase.on_poll_pends rel.1 =
        ok (pattern.detached.run_phase.RunPhase.Ended, pattern.detached.poll_end.PollEnd.Release)) ∧
    (∃ rel, pattern.detached.run_phase.RunPhase.on_release .Woken = ok rel ∧
      pattern.detached.run_phase.RunPhase.on_poll_pends rel.1 =
        ok (pattern.detached.run_phase.RunPhase.Ended, pattern.detached.poll_end.PollEnd.Release)) := by
  refine ⟨?_, ?_, ⟨_, rfl, rfl⟩, ⟨_, rfl, rfl⟩⟩
  · cases phase <;> exact ⟨_, rfl, rfl, by simp⟩
  · cases phase <;> exact ⟨_, rfl, by simp⟩

/- Informal: all six properties hold of the Spec transitions by finite case analysis. -/
theorem spec_satisfies_phase_properties :
    DetachedRunPhase.Spec.OnlyWaitingHandsOverOnWake DetachedRunPhase.Spec.wakeStep ∧
    DetachedRunPhase.Spec.OnlyScheduledBeginsPoll DetachedRunPhase.Spec.pollBeginsStep ∧
    DetachedRunPhase.Spec.WakeDuringPollIsKept DetachedRunPhase.Spec.wakeStep DetachedRunPhase.Spec.pollPendsStep ∧
    DetachedRunPhase.Spec.EndedStaysEnded DetachedRunPhase.Spec.wakeStep DetachedRunPhase.Spec.pollBeginsStep
      DetachedRunPhase.Spec.turnLostStep ∧
    DetachedRunPhase.Spec.LostTurnReenablesWake DetachedRunPhase.Spec.turnLostStep DetachedRunPhase.Spec.wakeStep ∧
    DetachedRunPhase.Spec.ReleaseDropsOnce DetachedRunPhase.Spec.releaseStep DetachedRunPhase.Spec.pollPendsStep := by
  refine ⟨?_, ?_, rfl, ⟨rfl, rfl, rfl⟩, ⟨rfl, ?_⟩, ⟨?_, ?_, ?_, rfl, rfl⟩⟩
  · intro phase; cases phase <;> simp [DetachedRunPhase.Spec.wakeStep]
  · intro phase; cases phase <;> simp [DetachedRunPhase.Spec.pollBeginsStep]
  · intro phase h; cases phase <;> first | exact absurd rfl h | rfl
  · intro phase; cases phase <;> rfl
  · intro phase; cases phase <;> simp [DetachedRunPhase.Spec.releaseStep]
  · intro phase; cases phase <;> simp [DetachedRunPhase.Spec.pollPendsStep]

end DetachedRunPhase.Proofs
