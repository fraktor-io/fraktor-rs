import HeavyQueueGuard
/-
Proofs about `FatalDeliveryState`
(`crates/fraktor-actor-kernel-domain/src/executor/fatal_delivery_state.rs`, #1224, #2179),
against the Spec translated from `crates/fraktor-actor/specs/parallel_executor_lifecycle.qnt`:

| `parallel_executor_lifecycle.qnt` | theorem |
|---|---|
| `fatalRecordEscape` | `record_escape_refines`, `only_first_escape_captured` |
| `fatalBeginHandling` | `begin_handling_refines`, `no_double_handling` |
| `fatalRequestShutdown` | `request_shutdown_refines` |
| `fatalBeginShutdown` | `begin_shutdown_refines` |
| `fatalFinish` | `finish_refines` |
| `fatalState == FATAL_SHUTDOWN_REQUESTED` | `is_shutdown_requested_refines` |
| full lifecycle cycle | `full_cycle_returns_to_idle` |
-/
import RestartHistory.Funs
import FatalDelivery.Spec

namespace FatalDelivery.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustState := executor.fatal_delivery_state.FatalDeliveryState

/-- Abstraction map from Aeneas-extracted `FatalDeliveryState` to `Spec.State`. -/
def absState : RustState → FatalDelivery.Spec.State
  | .Idle => .idle
  | .Escaped => .escaped
  | .Handling => .handling
  | .ShutdownRequested => .shutdownRequested

/- Informal: case split on all four `FatalDeliveryState` variants; each variant matches
`Spec.recordEscape` identically. -/
theorem record_escape_refines (s : RustState) :
    ∃ next changed,
      executor.fatal_delivery_state.FatalDeliveryState.record_escape s = ok (next, changed) ∧
      (absState next, changed) = FatalDelivery.Spec.recordEscape (absState s) := by
  cases s <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: case split on all four `FatalDeliveryState` variants; each variant matches
`Spec.beginHandling` identically. -/
theorem begin_handling_refines (s : RustState) :
    ∃ next changed,
      executor.fatal_delivery_state.FatalDeliveryState.begin_handling s = ok (next, changed) ∧
      (absState next, changed) = FatalDelivery.Spec.beginHandling (absState s) := by
  cases s <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: case split on all four `FatalDeliveryState` variants; each variant matches
`Spec.requestShutdown` identically. -/
theorem request_shutdown_refines (s : RustState) :
    ∃ next changed,
      executor.fatal_delivery_state.FatalDeliveryState.request_shutdown s = ok (next, changed) ∧
      (absState next, changed) = FatalDelivery.Spec.requestShutdown (absState s) := by
  cases s <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: case split on all four `FatalDeliveryState` variants; each variant matches
`Spec.beginShutdown` identically. -/
theorem begin_shutdown_refines (s : RustState) :
    ∃ next changed,
      executor.fatal_delivery_state.FatalDeliveryState.begin_shutdown s = ok (next, changed) ∧
      (absState next, changed) = FatalDelivery.Spec.beginShutdown (absState s) := by
  cases s <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: case split on all four `FatalDeliveryState` variants; each variant matches
`Spec.finish` identically. -/
theorem finish_refines (s : RustState) :
    ∃ next changed,
      executor.fatal_delivery_state.FatalDeliveryState.finish s = ok (next, changed) ∧
      (absState next, changed) = FatalDelivery.Spec.finish (absState s) := by
  cases s <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: case split on all four `FatalDeliveryState` variants; `is_shutdown_requested`
returns `ok true` iff the state is `ShutdownRequested`. -/
theorem is_shutdown_requested_refines (s : RustState) :
    ∃ flag,
      executor.fatal_delivery_state.FatalDeliveryState.is_shutdown_requested s = ok flag ∧
      flag = FatalDelivery.Spec.isShutdownRequested (absState s) := by
  cases s <;> exact ⟨_, rfl, rfl⟩

/- Informal: `record_escape` succeeds (`changed = true`) iff the state is `Idle`, so only the
first escape is captured and any subsequent escape leaves the state unchanged. -/
theorem only_first_escape_captured (s : RustState) :
    ∃ next changed,
      executor.fatal_delivery_state.FatalDeliveryState.record_escape s = ok (next, changed) ∧
      (changed = true ↔ s = .Idle) ∧
      (changed = false → next = s) := by
  cases s <;> exact ⟨_, _, rfl, by simp, by simp⟩

/- Informal: `begin_handling` succeeds (`changed = true`) iff the state is `Escaped`, so double
handling from `Handling`, `ShutdownRequested`, or `Idle` is impossible. -/
theorem no_double_handling (s : RustState) :
    ∃ next changed,
      executor.fatal_delivery_state.FatalDeliveryState.begin_handling s = ok (next, changed) ∧
      (changed = true ↔ s = .Escaped) ∧
      (changed = false → next = s) := by
  cases s <;> exact ⟨_, _, rfl, by simp, by simp⟩

/- Informal: the full cycle `Idle -> Escaped -> Handling -> ShutdownRequested -> Handling -> Idle`
succeeds at every step and returns cleanly to `Idle`. -/
theorem full_cycle_returns_to_idle :
    executor.fatal_delivery_state.FatalDeliveryState.record_escape .Idle = ok (.Escaped, true) ∧
    executor.fatal_delivery_state.FatalDeliveryState.begin_handling .Escaped = ok (.Handling, true) ∧
    executor.fatal_delivery_state.FatalDeliveryState.request_shutdown .Handling =
      ok (.ShutdownRequested, true) ∧
    executor.fatal_delivery_state.FatalDeliveryState.begin_shutdown .ShutdownRequested =
      ok (.Handling, true) ∧
    executor.fatal_delivery_state.FatalDeliveryState.finish .Handling = ok (.Idle, true) := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

end FatalDelivery.Proofs
