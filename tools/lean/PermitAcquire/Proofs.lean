import HeavyQueueGuard
/-
Proofs about `PermitAcquireDecision::decide`
(`crates/fraktor-actor-kernel-domain/src/executor/permit_acquire_decision.rs`, #1630),
against the Spec translated from `crates/fraktor-actor/specs/inline_ticket_permit.qnt`:

| `inline_ticket_permit.qnt`    | theorem                             |
|-------------------------------|-------------------------------------|
| `decidePermitAcquire`         | `decide_refines`                    |
| `pooledTicketNeverRefused`    | `pooled_ticket_never_refused`       |
| `waiterHoldsNothing`          | `waiter_holds_nothing`              |
| `deferredOnlyWhenPooled`      | `deferred_only_when_pooled`         |
| `ticketCall` (cross-system)   | `cross_system_busy_ticket_defers`   |
| `call` (non-waiting system)   | `non_waiting_busy_refuses`          |
-/
import RestartHistory.Funs
import PermitAcquire.Spec

namespace PermitAcquire.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

/-- Abstraction map from the Aeneas-extracted Rust enum `PermitAcquireDecision` to the
Quint-translated `Spec.Decision`. -/
def absDecision :
    executor.permit_acquire_decision.PermitAcquireDecision → PermitAcquire.Spec.Decision
  | .Reuse  => .reuse
  | .Take   => .take
  | .Wait   => .wait
  | .Defer  => .defer
  | .Refuse => .refuse

/- Informal: `PermitAcquireDecision::decide` branches on the five Booleans in the exact same
order as `Spec.decidePermitAcquire` and never fails (`ok _`), so case-splitting on the five
Booleans closes the refinement directly. -/
theorem decide_refines
    (sameContextHolds permitFree systemWaits callerCanWait mayDefer : Bool) :
    ∃ d,
      executor.permit_acquire_decision.PermitAcquireDecision.decide
        sameContextHolds permitFree systemWaits callerCanWait mayDefer = ok d ∧
      absDecision d =
        PermitAcquire.Spec.decidePermitAcquire
          sameContextHolds permitFree systemWaits callerCanWait mayDefer := by
  cases sameContextHolds <;> cases permitFree <;> cases systemWaits <;>
    cases callerCanWait <;> cases mayDefer <;>
    exact ⟨_, rfl, rfl⟩

/- Informal: when `systemWaits = true` and `mayDefer = true`, every branch of
`decidePermitAcquire` produces one of `reuse`, `take`, `wait`, or `defer`, never `refuse`. -/
theorem pooled_ticket_never_refused
    (sameContextHolds permitFree systemWaits callerCanWait mayDefer : Bool) :
    PermitAcquire.Spec.PooledTicketNeverRefused systemWaits mayDefer
      (PermitAcquire.Spec.decidePermitAcquire
        sameContextHolds permitFree systemWaits callerCanWait mayDefer) := by
  intro hWaits hDefer
  subst hWaits; subst hDefer
  cases sameContextHolds <;> cases permitFree <;> cases callerCanWait <;> decide

/- Informal: `decidePermitAcquire` returns `wait` only inside the `systemWaits = true` and
`callerCanWait = true` branch, so W1 holds on every input. -/
theorem waiter_holds_nothing
    (sameContextHolds permitFree systemWaits callerCanWait mayDefer : Bool) :
    PermitAcquire.Spec.WaiterHoldsNothing systemWaits callerCanWait
      (PermitAcquire.Spec.decidePermitAcquire
        sameContextHolds permitFree systemWaits callerCanWait mayDefer) := by
  unfold PermitAcquire.Spec.WaiterHoldsNothing
  cases sameContextHolds <;> cases permitFree <;> cases systemWaits <;>
    cases callerCanWait <;> cases mayDefer <;> decide

/- Informal: `decidePermitAcquire` returns `defer` only when the caller does not hold the permit,
the permit is busy, the system waits, the caller cannot wait under W1, and deferral is allowed. -/
theorem deferred_only_when_pooled
    (sameContextHolds permitFree systemWaits callerCanWait mayDefer : Bool) :
    PermitAcquire.Spec.DeferredOnlyWhenPooled
      sameContextHolds permitFree systemWaits callerCanWait mayDefer
      (PermitAcquire.Spec.decidePermitAcquire
        sameContextHolds permitFree systemWaits callerCanWait mayDefer) := by
  unfold PermitAcquire.Spec.DeferredOnlyWhenPooled
  cases sameContextHolds <;> cases permitFree <;> cases systemWaits <;>
    cases callerCanWait <;> cases mayDefer <;> decide

/- Informal: the #1630 cross-system inline tell scenario (`sameContextHolds = false`,
`permitFree = false`, `systemWaits = true`, `callerCanWait = false`, `mayDefer = true`)
always yields `Defer`. -/
theorem cross_system_busy_ticket_defers :
    executor.permit_acquire_decision.PermitAcquireDecision.decide false false true false true =
      ok executor.permit_acquire_decision.PermitAcquireDecision.Defer := rfl

/- Informal: a busy non-waiting system (`sameContextHolds = false`, `permitFree = false`,
`systemWaits = false`) always refuses regardless of `callerCanWait` and `mayDefer`. -/
theorem non_waiting_busy_refuses (callerCanWait mayDefer : Bool) :
    executor.permit_acquire_decision.PermitAcquireDecision.decide
      false false false callerCanWait mayDefer =
      ok executor.permit_acquire_decision.PermitAcquireDecision.Refuse := by
  cases callerCanWait <;> cases mayDefer <;> rfl

end PermitAcquire.Proofs
