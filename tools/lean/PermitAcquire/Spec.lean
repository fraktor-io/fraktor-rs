import HeavyQueueGuard
/-
The permit acquisition decision for pooled tickets, translated from the Quint model
`crates/fraktor-actor/specs/inline_ticket_permit.qnt` (#1630), which is checked by Quint Verify
and replayed against the Rust implementation by
`crates/fraktor-actor/tests/inline_ticket_permit_mbt_test.rs`.

What is translated:

| `inline_ticket_permit.qnt`    | here                  |
|-------------------------------|-----------------------|
| `REUSE` .. `REFUSE`           | `Decision`            |
| `decidePermitAcquire`         | `decidePermitAcquire` |
| `pooledTicketNeverRefused`    | `PooledTicketNeverRefused` |
| `waiterHoldsNothing` (W1)     | `WaiterHoldsNothing`  |
| `deferredOnlyWhenPooled`      | `DeferredOnlyWhenPooled` |
-/

namespace PermitAcquire.Spec

/-- The five outcomes of `decidePermitAcquire` in `inline_ticket_permit.qnt`. -/
inductive Decision where
  | reuse
  | take
  | wait
  | defer
  | refuse
  deriving DecidableEq, Repr

/-- `decidePermitAcquire` from `crates/fraktor-actor/specs/inline_ticket_permit.qnt`. -/
def decidePermitAcquire
    (sameContextHolds permitFree systemWaits callerCanWait mayDefer : Bool) : Decision :=
  if sameContextHolds then .reuse
  else if permitFree then .take
  else if systemWaits then
    if callerCanWait then .wait
    else if mayDefer then .defer
    else .refuse
  else .refuse

/-- `pooledTicketNeverRefused`: a pooled ticket (`systemWaits = true`, `mayDefer = true`) is never
refused. -/
def PooledTicketNeverRefused (systemWaits mayDefer : Bool) (d : Decision) : Prop :=
  systemWaits = true → mayDefer = true → d ≠ .refuse

/-- `waiterHoldsNothing` (W1): `wait` is chosen only when `callerCanWait = true` and
`systemWaits = true`. -/
def WaiterHoldsNothing (systemWaits callerCanWait : Bool) (d : Decision) : Prop :=
  d = .wait → systemWaits = true ∧ callerCanWait = true

/-- `deferredOnlyWhenPooled`: `defer` is chosen only when `systemWaits = true`,
`mayDefer = true`, the caller does not hold this permit, the permit is busy, and W1 forbids
waiting. -/
def DeferredOnlyWhenPooled
    (sameContextHolds permitFree systemWaits callerCanWait mayDefer : Bool) (d : Decision) : Prop :=
  d = .defer →
    sameContextHolds = false ∧
    permitFree = false ∧
    systemWaits = true ∧
    callerCanWait = false ∧
    mayDefer = true

end PermitAcquire.Spec
