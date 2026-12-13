import HeavyQueueGuard
/-
Proofs about `CallingThreadLockDecision::decide`
(`crates/fraktor-actor-kernel-domain/src/executor/calling_thread_lock_decision.rs`, #1224, #2179),
against the Spec translated from `crates/fraktor-actor/specs/parallel_executor_lifecycle.qnt`:

| `parallel_executor_lifecycle.qnt` | theorem |
|---|---|
| `decideCallingThreadLock` | `decide_refines` |
| same-thread reentry non-deadlock | `reentry_never_blocks` |
| idle actor processes on sender | `free_actor_with_work_acquires` |
| wait only when held by other | `wait_only_when_busy_with_work` |
| no work finishes immediately | `no_work_non_reentrant_is_done` |
-/
import RestartHistory.Funs
import CallingThreadLock.Spec

namespace CallingThreadLock.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustDecision := executor.calling_thread_lock_decision.CallingThreadLockDecision

/-- Abstraction map from Aeneas-extracted `CallingThreadLockDecision` to `Spec.Action`. -/
def absDecision : RustDecision → CallingThreadLock.Spec.Action
  | .EnqueueOnly => .enqueueOnly
  | .AcquireAndProcess => .acquireAndProcess
  | .WaitAndRetry => .waitAndRetry
  | .Done => .done

/- Informal: `CallingThreadLockDecision::decide` branches on the three Booleans in the exact same
order as `Spec.decideCallingThreadLock` and never fails, so exhaustive case splitting closes
the refinement directly. -/
theorem decide_refines (isHeldByCurrent isFree hasWork : Bool) :
    ∃ d,
      executor.calling_thread_lock_decision.CallingThreadLockDecision.decide
        isHeldByCurrent isFree hasWork = ok d ∧
      absDecision d =
        CallingThreadLock.Spec.decideCallingThreadLock isHeldByCurrent isFree hasWork := by
  cases isHeldByCurrent <;> cases isFree <;> cases hasWork <;> exact ⟨_, rfl, rfl⟩

/- Informal: when `isHeldByCurrent = true`, `decide` returns `ok .EnqueueOnly` regardless of
`isFree` and `hasWork`, ensuring same-thread reentry never deadlocks. -/
theorem reentry_never_blocks (isHeldByCurrent isFree hasWork : Bool) :
    CallingThreadLock.Spec.ReentryNeverBlocks isHeldByCurrent
      (CallingThreadLock.Spec.decideCallingThreadLock isHeldByCurrent isFree hasWork) := by
  intro hHeld
  subst hHeld
  rfl

/- Informal: when `isHeldByCurrent = false`, `isFree = true`, and `hasWork = true`,
`decideCallingThreadLock` yields `.acquireAndProcess`. -/
theorem free_actor_with_work_acquires (isHeldByCurrent isFree hasWork : Bool) :
    CallingThreadLock.Spec.FreeActorWithWorkAcquires isHeldByCurrent isFree hasWork
      (CallingThreadLock.Spec.decideCallingThreadLock isHeldByCurrent isFree hasWork) := by
  intro hHeld hFree hWork
  subst hHeld; subst hFree; subst hWork
  rfl

/- Informal: `waitAndRetry` is produced iff `isHeldByCurrent = false`, `isFree = false`, and
`hasWork = true`. -/
theorem wait_only_when_busy_with_work (isHeldByCurrent isFree hasWork : Bool) :
    CallingThreadLock.Spec.WaitOnlyWhenBusyWithWork isHeldByCurrent isFree hasWork
      (CallingThreadLock.Spec.decideCallingThreadLock isHeldByCurrent isFree hasWork) := by
  unfold CallingThreadLock.Spec.WaitOnlyWhenBusyWithWork
  cases isHeldByCurrent <;> cases isFree <;> cases hasWork <;> decide

/- Informal: when not reentrant and `hasWork = false`, `decide` returns `ok .Done`. -/
theorem no_work_non_reentrant_is_done (isFree : Bool) :
    executor.calling_thread_lock_decision.CallingThreadLockDecision.decide
      false isFree false = ok .Done := by
  cases isFree <;> rfl

end CallingThreadLock.Proofs
