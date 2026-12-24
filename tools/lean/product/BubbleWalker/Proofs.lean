/-
Proofs about `BubbleWalkerState`
(`crates/actor/kernel-domain/src/actor/actor_ref_provider/bubble_walker_state.rs`, #2688), against
the Spec translated from `crates/actor/bundle/specs/bubble_walker.qnt`:

| `bubble_walker.qnt` | theorem |
|---|---|
| `receive` | `receive_refines` |
| `now.walker == Walking` | `is_walking_refines` |
| the first end or failure of `/` decides | `the_first_decision_stays` |
| `CompleteTermination` | `completes_only_with_the_end` |
| `StopRoot` | `stops_the_root_only_for_its_failure` |
| nothing completes after a failure of `/` | `a_failed_root_stays_failed`, `nothing_completes_after_a_failure` |
-/
import RestartHistory.Funs
import BubbleWalker.Spec

namespace BubbleWalker.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustState := actor.actor_ref_provider.bubble_walker_state.BubbleWalkerState
abbrev RustAction := actor.actor_ref_provider.bubble_walker_action.BubbleWalkerAction
abbrev RustKind := dispatch.mailbox.closed_system_message_kind.ClosedSystemMessageKind

/-- Abstraction from the extracted `BubbleWalkerState` to `Spec.Walker`. -/
def absState : RustState → BubbleWalker.Spec.Walker
  | .Walking => .walking
  | .Ended => .rootEnded
  | .Failed => .rootFailed

/-- Abstraction from the extracted `BubbleWalkerAction` to `Spec.Action`. -/
def absAction : RustAction → BubbleWalker.Spec.Action
  | .Ignore => .ignore
  | .CompleteTermination => .completeTermination
  | .StopRoot => .stopRoot
  | .ReportUnexpected => .reportUnexpected

/-- Abstraction from the extracted `ClosedSystemMessageKind` to `Spec.Kind`. -/
def absKind : RustKind → BubbleWalker.Spec.Kind
  | .Create => .create
  | .Suspend => .suspend
  | .Resume => .resume
  | .Recreate => .recreate
  | .Failed => .failed
  | .Terminate => .terminate
  | .Supervise => .supervise
  | .Watch => .watch
  | .Unwatch => .unwatch
  | .DeathWatchNotification => .deathWatchNotification

/- Informal: case split on the three states and the ten kinds of message; each pair matches
`Spec.receive`. -/
theorem receive_refines (walker : RustState) (kind : RustKind) :
    ∃ next does,
      actor.actor_ref_provider.bubble_walker_state.BubbleWalkerState.receive walker kind = ok (next, does) ∧
      (absState next, absAction does) = BubbleWalker.Spec.receive (absState walker) (absKind kind) := by
  cases walker <;> cases kind <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: case split on the three states; only `Walking` answers `true`. -/
theorem is_walking_refines (walker : RustState) :
    ∃ flag,
      actor.actor_ref_provider.bubble_walker_state.BubbleWalkerState.is_walking walker = ok flag ∧
      flag = BubbleWalker.Spec.isWalking (absState walker) := by
  cases walker <;> exact ⟨_, rfl, rfl⟩

/- Informal: once `/` has ended or failed, every message leaves the walker as it is, and the walker
does nothing about it (`ActorRefProvider.scala:483`). -/
theorem the_first_decision_stays (walker : RustState) (kind : RustKind) :
    ∃ next does,
      actor.actor_ref_provider.bubble_walker_state.BubbleWalkerState.receive walker kind = ok (next, does) ∧
      (walker ≠ .Walking → next = walker ∧ does = .Ignore) := by
  cases walker <;> cases kind <;> exact ⟨_, _, rfl, by simp⟩

/- Informal: the termination completes for the end of `/` alone, and only while the walker walks
(`ActorRefProvider.scala:464-468`, `:490`). -/
theorem completes_only_with_the_end (walker : RustState) (kind : RustKind) :
    ∃ next does,
      actor.actor_ref_provider.bubble_walker_state.BubbleWalkerState.receive walker kind = ok (next, does) ∧
      (does = .CompleteTermination ↔ walker = .Walking ∧ kind = .DeathWatchNotification) := by
  cases walker <;> cases kind <;> exact ⟨_, _, rfl, by simp⟩

/- Informal: the walker stops `/` for a failure of `/` alone, and only while it walks
(`ActorRefProvider.scala:485-488`). -/
theorem stops_the_root_only_for_its_failure (walker : RustState) (kind : RustKind) :
    ∃ next does,
      actor.actor_ref_provider.bubble_walker_state.BubbleWalkerState.receive walker kind = ok (next, does) ∧
      (does = .StopRoot ↔ walker = .Walking ∧ kind = .Failed) := by
  cases walker <;> cases kind <;> exact ⟨_, _, rfl, by simp⟩

/- Informal: by induction on the messages; a walker that has heard of a failure takes each of them
without a change. -/
theorem a_failed_root_stays_failed (kinds : List BubbleWalker.Spec.Kind) :
    BubbleWalker.Spec.after .rootFailed kinds = .rootFailed := by
  induction kinds with
  | nil => rfl
  | cons _ _ ih => exact ih

/- Informal: whatever comes after a failure of `/`, also its end, completes nothing. So the
termination of the system stays open for good. -/
theorem nothing_completes_after_a_failure (kinds : List BubbleWalker.Spec.Kind)
    (kind : BubbleWalker.Spec.Kind) :
    (BubbleWalker.Spec.receive (BubbleWalker.Spec.after .rootFailed kinds) kind).2 = .ignore := by
  simp [a_failed_root_stays_failed, BubbleWalker.Spec.receive]

end BubbleWalker.Proofs
