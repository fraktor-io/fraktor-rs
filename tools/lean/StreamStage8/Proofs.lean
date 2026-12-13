import HeavyQueueGuard
/-
Proofs about `fraktor-stream-kernel-domain::termination_signal` (#1896, stage 8B) against the
stage 8A Quint specification:

| Theorem | Quint spec | Quint invariant / action |
|---|---|---|
| `first_signal_sets_the_result` | `kill_switch.qnt` | `triggerShutdown` / `triggerAbort` (`applySignal`), `signalFirstWins` |
| `later_signal_changes_nothing` | `kill_switch.qnt` | `ignoredSignal`, `signalFirstWins` |
| `listener_after_signal_receives_it` | `kill_switch.qnt` | `materialize0` / `materialize1` (signal set: terminate at once) |
| `listener_before_signal_is_registered` | `kill_switch.qnt` | `materialize0` / `materialize1` (no signal: register) |

The `.qnt` file is under `crates/fraktor-stream-kernel/specs/`.
-/
import StreamStage8.Types
import StreamStage8.Funs

namespace StreamStage8.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

open termination_signal.termination_state termination_signal.signal_kind termination_signal.listener_registration

/- Informal: an untriggered state takes the first `shutdown` or `abort` and reports it applied. -/
theorem first_signal_sets_the_result (kind : SignalKind) :
    TerminationState.try_complete TerminationState.Open kind = ok (TerminationState.Signaled kind, true) := by
  unfold TerminationState.try_complete
  rfl

/- Informal: once triggered, any later signal returns the same state and reports it ignored. -/
theorem later_signal_changes_nothing (first later : SignalKind) :
    TerminationState.try_complete (TerminationState.Signaled first) later = ok (TerminationState.Signaled first, false) := by
  unfold TerminationState.try_complete
  rfl

/- Informal: a listener created after the signal is not kept and receives the existing result. -/
theorem listener_after_signal_receives_it (kind : SignalKind) :
    TerminationState.register (TerminationState.Signaled kind) = ok (ListenerRegistration.Immediate kind) := by
  unfold TerminationState.register
  rfl

/- Informal: a listener created before any signal is kept until the result is set. -/
theorem listener_before_signal_is_registered :
    TerminationState.register TerminationState.Open = ok ListenerRegistration.Registered := by
  unfold TerminationState.register
  rfl

end StreamStage8.Proofs
