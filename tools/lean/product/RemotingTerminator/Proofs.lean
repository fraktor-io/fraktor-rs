/-
Proofs about `RemotingTerminatorPhase::transition`
(`crates/remote/kernel-domain/src/shutdown/remoting_terminator_phase.rs`, #453) against the Spec
translated from `crates/remote/kernel/specs/interface/remoting_terminator_contract.qnt`.
Every theorem covers all phases and all events.

| `remoting_terminator_contract.qnt` | theorem |
|---|---|
| the five `pure def`s of the steps | `transition_refines` |
| `registersWithInternalsOnly` | `registers_iff_internals_arrive_first` |
| `transportWaitsForDaemon` | `transport_shuts_down_iff_daemon_is_done`, `effects_follow_the_plan` |
| `systemWaitsForTransport` | `hook_completes_iff_transport_ended`, `effects_follow_the_plan` |
| `phaseMatchesProgress` | `unhandled_iff_phase_stays`, `finished_is_absorbing` |
-/
import RemotingTerminator.Funs
import RemotingTerminator.Spec

namespace RemotingTerminator.Proofs

open Aeneas Aeneas.Std Result fraktor_remote_kernel_domain

abbrev RustPhase := shutdown.remoting_terminator_phase.RemotingTerminatorPhase
abbrev RustEvent := shutdown.remoting_terminator_event.RemotingTerminatorEvent
abbrev RustAction := shutdown.remoting_terminator_action.RemotingTerminatorAction

/-- Abstraction from the extracted phase to `Spec.Phase`. -/
def absPhase : RustPhase → Spec.Phase
  | .Uninitialized => .uninitialized
  | .Idle => .idle
  | .WaitDaemonShutdown => .waitDaemonShutdown
  | .WaitTransportShutdown => .waitTransportShutdown
  | .Finished => .finished

/-- Abstraction from the extracted event to `Spec.Event`. -/
def absEvent : RustEvent → Spec.Event
  | .InternalsReceived => .internals
  | .TerminationRequested => .terminationHook
  | .DaemonDone => .terminationHookDone
  | .TransportDone => .done
  | .TransportFailed => .failure
  | .Other => .other

/-- Abstraction from the extracted action to `Spec.Effect`. -/
def absAction : RustAction → Spec.Effect
  | .RegisterHook => .register
  | .NotifyDaemon => .notifyDaemon
  | .ShutDownTransport => .shutDownTransport
  | .CompleteHook failed => .complete failed
  | .Unhandled => .unhandled

/- Informal: both sides are tables over five phases and six events. -/
theorem transition_refines (phase : RustPhase) (event : RustEvent) :
    ∃ next action,
      shutdown.remoting_terminator_phase.RemotingTerminatorPhase.transition phase event =
        ok (next, action) ∧
      (absPhase next, absAction action) = Spec.step (absPhase phase) (absEvent event) := by
  cases phase <;> cases event <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: only the first `Internals` registers the hook. -/
theorem registers_iff_internals_arrive_first (phase : Spec.Phase) (event : Spec.Event) :
    (Spec.step phase event).2 = .register ↔ phase = .uninitialized ∧ event = .internals := by
  cases phase <;> cases event <;> decide

/- Informal: the transport shuts down when the daemon answers its hook, and at no other time. -/
theorem transport_shuts_down_iff_daemon_is_done (phase : Spec.Phase) (event : Spec.Event) :
    (Spec.step phase event).2 = .shutDownTransport ↔
      phase = .waitDaemonShutdown ∧ event = .terminationHookDone := by
  cases phase <;> cases event <;> decide

/- Informal: the guardian gets its answer for a success and for a failure of the transport. -/
theorem hook_completes_iff_transport_ended (phase : Spec.Phase) (event : Spec.Event) :
    (∃ failed, (Spec.step phase event).2 = .complete failed) ↔
      phase = .waitTransportShutdown ∧ (event = .done ∨ event = .failure) := by
  cases phase <;> cases event <;> simp [Spec.step]

/- Informal: each effect moves the actor on, and an unhandled message leaves it where it is. -/
theorem unhandled_iff_phase_stays (phase : Spec.Phase) (event : Spec.Event) :
    (Spec.step phase event).2 = .unhandled ↔ (Spec.step phase event).1 = phase := by
  cases phase <;> cases event <;> decide

/- Informal: nothing happens after the answer to the guardian. -/
theorem finished_is_absorbing (event : Spec.Event) :
    Spec.step .finished event = (.finished, .unhandled) := by
  cases event <;> rfl

/- Informal: by induction on the messages. An unhandled one leaves the plan as it is, and any other
one does the first thing of the plan. So no message order repeats, skips or swaps a step. -/
theorem effects_follow_the_plan (events : List Spec.Event) (phase : Spec.Phase) :
    ∃ failed, Spec.effects phase events <+: Spec.plan failed phase := by
  induction events generalizing phase with
  | nil => exact ⟨false, List.nil_prefix⟩
  | cons event rest ih =>
    obtain ⟨idle, hIdle⟩ := ih .idle
    obtain ⟨daemon, hDaemon⟩ := ih .waitDaemonShutdown
    obtain ⟨transport, hTransport⟩ := ih .waitTransportShutdown
    obtain ⟨_, hFinished⟩ := ih .finished
    cases phase <;> cases event
    case uninitialized.internals => exact ⟨idle, List.cons_prefix_cons.mpr ⟨rfl, hIdle⟩⟩
    case idle.terminationHook => exact ⟨daemon, List.cons_prefix_cons.mpr ⟨rfl, hDaemon⟩⟩
    case waitDaemonShutdown.terminationHookDone =>
      exact ⟨transport, List.cons_prefix_cons.mpr ⟨rfl, hTransport⟩⟩
    case waitTransportShutdown.done => exact ⟨false, List.cons_prefix_cons.mpr ⟨rfl, hFinished⟩⟩
    case waitTransportShutdown.failure => exact ⟨true, List.cons_prefix_cons.mpr ⟨rfl, hFinished⟩⟩
    all_goals exact ih _

end RemotingTerminator.Proofs
