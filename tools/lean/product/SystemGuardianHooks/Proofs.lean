/-
Full-domain proofs about `SystemGuardianPhase::transition`
(`crates/actor/kernel-domain/src/actor/actor_ref_provider/system_guardian_phase.rs`, #2446)
against `SystemGuardianHooks.Spec`, derived from Apache Pekko v2.0.0
`ActorRefProvider.scala:338-381`.
-/
import RestartHistory.Funs
import SystemGuardianHooks.Spec

namespace SystemGuardianHooks.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustPhase := actor.actor_ref_provider.system_guardian_phase.SystemGuardianPhase
abbrev RustEvent := actor.actor_ref_provider.system_guardian_event.SystemGuardianEvent
abbrev RustAction := actor.actor_ref_provider.system_guardian_action.SystemGuardianAction

/-- Abstraction from extracted `SystemGuardianPhase` to `Spec.Phase`. -/
def absPhase : RustPhase → SystemGuardianHooks.Spec.Phase
  | .Running => .running
  | .Terminating => .terminating
  | .Stopped => .stopped

/-- Abstraction from extracted `SystemGuardianAction` to `Spec.Action`. -/
def absAction : RustAction → SystemGuardianHooks.Spec.Action
  | .RegisterAndWatchHook => .registerAndWatchHook
  | .StopChild => .stopChild
  | .RemoveHook => .removeHook
  | .NotifyHooks => .notifyHooks
  | .StopLoggersAndSelf => .stopLoggersAndSelf
  | .Unhandled => .unhandled
  | .Ignore => .ignore

/-- Abstraction from extracted `SystemGuardianEvent` to `Spec.Event`. -/
def absEvent : RustEvent → SystemGuardianHooks.Spec.Event
  | .RegisterHook fromDeadLetters isSelf => .registerHook fromDeadLetters isSelf
  | .StopChild => .stopChild
  | .UserTerminated hasHooks => .userTerminated hasHooks
  | .HookTerminated rem => .hookTerminated rem.val
  | .HookDone rem => .hookDone rem.val
  | .Other => .other

/- Informal: full-domain refinement over every phase, boolean flag, and `usize` hook count. -/
theorem transition_refines (phase : RustPhase) (event : RustEvent) :
    ∃ next action,
      actor.actor_ref_provider.system_guardian_phase.SystemGuardianPhase.transition phase event =
        ok (next, action) ∧
      (absPhase next, absAction action) =
        SystemGuardianHooks.Spec.transition (absPhase phase) (absEvent event) := by
  cases phase with
  | Running =>
    cases event with
    | RegisterHook b1 b2 =>
      cases b1 <;> cases b2 <;> exact ⟨_, _, rfl, rfl⟩
    | StopChild => exact ⟨_, _, rfl, rfl⟩
    | UserTerminated b =>
      cases b <;> exact ⟨_, _, rfl, rfl⟩
    | HookTerminated rem => exact ⟨_, _, rfl, rfl⟩
    | HookDone rem => exact ⟨_, _, rfl, rfl⟩
    | Other => exact ⟨_, _, rfl, rfl⟩
  | Terminating =>
    cases event with
    | RegisterHook _ _ => exact ⟨_, _, rfl, rfl⟩
    | StopChild => exact ⟨_, _, rfl, rfl⟩
    | UserTerminated _ => exact ⟨_, _, rfl, rfl⟩
    | HookTerminated rem =>
      dsimp only [actor.actor_ref_provider.system_guardian_phase.SystemGuardianPhase.transition,
        absPhase, absEvent]
      by_cases h0 : rem = 0#usize
      · subst h0
        exact ⟨_, _, rfl, rfl⟩
      · have hpos : rem.val ≠ 0 := by
          intro hv
          apply h0
          exact UScalar.eq_of_val_eq hv
        cases hval : rem.val with
        | zero => exact False.elim (hpos hval)
        | succ k =>
          refine ⟨.Terminating, .RemoveHook, ?_, ?_⟩
          · simp
          · rfl
    | HookDone rem =>
      dsimp only [actor.actor_ref_provider.system_guardian_phase.SystemGuardianPhase.transition,
        absPhase, absEvent]
      by_cases h0 : rem = 0#usize
      · subst h0
        exact ⟨_, _, rfl, rfl⟩
      · have hpos : rem.val ≠ 0 := by
          intro hv
          apply h0
          exact UScalar.eq_of_val_eq hv
        cases hval : rem.val with
        | zero => exact False.elim (hpos hval)
        | succ k =>
          refine ⟨.Terminating, .RemoveHook, ?_, ?_⟩
          · simp
          · rfl
    | Other => exact ⟨_, _, rfl, rfl⟩
  | Stopped =>
    cases event <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: once `/system` enters `stopped`, every subsequent event keeps it in `stopped` and
never triggers `stopLoggersAndSelf` or `notifyHooks` (`ActorRefProvider.scala:374-377`). -/
theorem stopped_is_absorbing (events : List SystemGuardianHooks.Spec.Event) :
    SystemGuardianHooks.Spec.after .stopped events = .stopped := by
  induction events with
  | nil => rfl
  | cons e rest ih =>
    cases e <;> exact ih

theorem stopped_never_stops_again (events : List SystemGuardianHooks.Spec.Event) :
    SystemGuardianHooks.Spec.stopCount .stopped events = 0 := by
  induction events with
  | nil => rfl
  | cons e rest ih =>
    cases e <;> simp [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition, ih]

theorem stopped_never_notifies_again (events : List SystemGuardianHooks.Spec.Event) :
    SystemGuardianHooks.Spec.notifyCount .stopped events = 0 := by
  induction events with
  | nil => rfl
  | cons e rest ih =>
    cases e <;> simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition, ih]

/- Informal: once `/system` is `terminating`, it never notifies hooks again and stops loggers and
itself at most once (`ActorRefProvider.scala:364-377`). -/
theorem terminating_never_notifies_again (events : List SystemGuardianHooks.Spec.Event) :
    SystemGuardianHooks.Spec.notifyCount .terminating events = 0 := by
  induction events with
  | nil => rfl
  | cons e rest ih =>
    cases e with
    | hookDone n =>
      cases n with
      | zero =>
        simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition,
          stopped_never_notifies_again]
      | succ k =>
        simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition, ih]
    | hookTerminated n =>
      cases n with
      | zero =>
        simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition,
          stopped_never_notifies_again]
      | succ k =>
        simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition, ih]
    | registerHook _ _ =>
      simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition, ih]
    | stopChild =>
      simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition, ih]
    | userTerminated _ =>
      simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition, ih]
    | other =>
      simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition, ih]

theorem terminating_stops_at_most_once (events : List SystemGuardianHooks.Spec.Event) :
    SystemGuardianHooks.Spec.stopCount .terminating events ≤ 1 := by
  induction events with
  | nil => simp [SystemGuardianHooks.Spec.stopCount]
  | cons e rest ih =>
    cases e with
    | hookDone n =>
      cases n with
      | zero =>
        simp [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition,
          stopped_never_stops_again]
      | succ k =>
        simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
    | hookTerminated n =>
      cases n with
      | zero =>
        simp [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition,
          stopped_never_stops_again]
      | succ k =>
        simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
    | registerHook _ _ =>
      simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
    | stopChild =>
      simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
    | userTerminated _ =>
      simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
    | other =>
      simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih

/- Informal: from any starting phase, across any finite event trace, `/system` stops loggers and
itself at most once and notifies registered hooks at most once (`ActorRefProvider.scala:344-381`). -/
theorem stops_at_most_once (phase : SystemGuardianHooks.Spec.Phase)
    (events : List SystemGuardianHooks.Spec.Event) :
    SystemGuardianHooks.Spec.stopCount phase events ≤ 1 := by
  cases phase with
  | stopped =>
    rw [stopped_never_stops_again]
    exact Nat.zero_le 1
  | terminating =>
    exact terminating_stops_at_most_once events
  | running =>
    induction events with
    | nil => simp [SystemGuardianHooks.Spec.stopCount]
    | cons e rest ih =>
      cases e with
      | registerHook b1 b2 =>
        cases b1 <;> cases b2 <;>
          simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
      | stopChild =>
        simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
      | userTerminated hasHooks =>
        cases hasHooks with
        | false =>
          simp [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition,
            stopped_never_stops_again]
        | true =>
          simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using
            terminating_stops_at_most_once rest
      | hookTerminated _ =>
        simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
      | hookDone _ =>
        simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih
      | other =>
        simpa [SystemGuardianHooks.Spec.stopCount, SystemGuardianHooks.Spec.transition] using ih

theorem notifies_hooks_at_most_once (phase : SystemGuardianHooks.Spec.Phase)
    (events : List SystemGuardianHooks.Spec.Event) :
    SystemGuardianHooks.Spec.notifyCount phase events ≤ 1 := by
  cases phase with
  | stopped =>
    rw [stopped_never_notifies_again]
    exact Nat.zero_le 1
  | terminating =>
    rw [terminating_never_notifies_again]
    exact Nat.zero_le 1
  | running =>
    induction events with
    | nil => simp [SystemGuardianHooks.Spec.notifyCount]
    | cons e rest ih =>
      cases e with
      | registerHook b1 b2 =>
        cases b1 <;> cases b2 <;>
          simpa [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition] using ih
      | stopChild =>
        simpa [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition] using ih
      | userTerminated hasHooks =>
        cases hasHooks with
        | false =>
          simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition,
            stopped_never_notifies_again]
        | true =>
          simp [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition,
            terminating_never_notifies_again]
      | hookTerminated _ =>
        simpa [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition] using ih
      | hookDone _ =>
        simpa [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition] using ih
      | other =>
        simpa [SystemGuardianHooks.Spec.notifyCount, SystemGuardianHooks.Spec.transition] using ih

/- Informal: `stopLoggersAndSelf` fires only when no hook remains (`ActorRefProvider.scala:374`). -/
theorem stops_only_when_no_hook_left (phase : SystemGuardianHooks.Spec.Phase)
    (event : SystemGuardianHooks.Spec.Event) :
    (SystemGuardianHooks.Spec.transition phase event).2 = .stopLoggersAndSelf ↔
      (phase = .running ∧ event = .userTerminated false) ∨
      (phase = .terminating ∧ (event = .hookDone 0 ∨ event = .hookTerminated 0)) := by
  cases phase <;> cases event with
  | registerHook b1 b2 => cases b1 <;> cases b2 <;> simp [SystemGuardianHooks.Spec.transition]
  | stopChild => simp [SystemGuardianHooks.Spec.transition]
  | userTerminated b => cases b <;> simp [SystemGuardianHooks.Spec.transition]
  | hookTerminated n => cases n <;> simp [SystemGuardianHooks.Spec.transition]
  | hookDone n => cases n <;> simp [SystemGuardianHooks.Spec.transition]
  | other => simp [SystemGuardianHooks.Spec.transition]

/- Informal: registering a hook from `deadLetters` is always unhandled (`ActorRefProvider.scala:358`). -/
theorem dead_letters_register_always_unhandled (phase : SystemGuardianHooks.Spec.Phase)
    (isSelf : Bool) :
    (SystemGuardianHooks.Spec.transition phase (.registerHook true isSelf)).2 = .unhandled := by
  cases phase <;> rfl

/- Informal: while `terminating`, both `RegisterTerminationHook` and `StopChild` are unhandled
(`ActorRefProvider.scala:364-371`). -/
theorem terminating_leaves_register_and_stop_child_unhandled (fromDeadLetters isSelf : Bool) :
    SystemGuardianHooks.Spec.transition .terminating (.registerHook fromDeadLetters isSelf) =
      (.terminating, .unhandled) ∧
    SystemGuardianHooks.Spec.transition .terminating .stopChild =
      (.terminating, .unhandled) :=
  ⟨rfl, rfl⟩

end SystemGuardianHooks.Proofs
