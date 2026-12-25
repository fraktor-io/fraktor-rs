/-
The per-actor CallingThread lock decision translated from the Quint model
`crates/actor/bundle/specs/interface/parallel_executor_lifecycle_contract.qnt` (#1224, #2179).

What is translated:

| `parallel_executor_lifecycle.qnt` | here |
|---|---|
| `CT_ENQUEUE_ONLY` .. `CT_DONE` | `Action` |
| `decideCallingThreadLock` | `decideCallingThreadLock` |
| same-thread reentry non-deadlock | `ReentryNeverBlocks` |
| idle actor processes on sender | `FreeActorWithWorkAcquires` |
| wait only when held by other | `WaitOnlyWhenBusyWithWork` |
-/

namespace CallingThreadLock.Spec

/-- The four outcomes of `decideCallingThreadLock` in `parallel_executor_lifecycle.qnt`. -/
inductive Action where
  | enqueueOnly
  | acquireAndProcess
  | waitAndRetry
  | done
  deriving DecidableEq, Repr

/-- `decideCallingThreadLock` from `crates/actor/bundle/specs/interface/parallel_executor_lifecycle_contract.qnt`. -/
def decideCallingThreadLock (isHeldByCurrent isFree hasWork : Bool) : Action :=
  if isHeldByCurrent then .enqueueOnly
  else if !hasWork then .done
  else if isFree then .acquireAndProcess
  else .waitAndRetry

/-- Same-thread reentry always returns `enqueueOnly` and never waits (non-deadlock). -/
def ReentryNeverBlocks (isHeldByCurrent : Bool) (a : Action) : Prop :=
  isHeldByCurrent = true → a = .enqueueOnly

/-- When the current thread does not hold the lock, the lock is free, and work exists,
the caller acquires and processes on the sender thread. -/
def FreeActorWithWorkAcquires (isHeldByCurrent isFree hasWork : Bool) (a : Action) : Prop :=
  isHeldByCurrent = false → isFree = true → hasWork = true → a = .acquireAndProcess

/-- `waitAndRetry` is chosen iff another thread holds the lock and work remains. -/
def WaitOnlyWhenBusyWithWork (isHeldByCurrent isFree hasWork : Bool) (a : Action) : Prop :=
  a = .waitAndRetry ↔ (isHeldByCurrent = false ∧ isFree = false ∧ hasWork = true)

end CallingThreadLock.Spec
