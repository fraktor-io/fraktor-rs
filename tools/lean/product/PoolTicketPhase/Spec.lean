/-
The steps of one ticket that has the default pool settle the end of a system, translated from the
Quint model `crates/actor/kernel/specs/impl/settle_ticket_impl.qnt` (#2889). The model keeps the
contract `crates/actor/kernel/specs/boundary/settle_ticket_boundary.qnt`, which cites Pekko v2.0.0
(`ActorSystem.scala:1031`, `:1120-1148`, `:1335-1363`): the threads of the dispatchers complete
the end that a call has started, without another call.

What is translated, with `rule == "kernel"`:

| `settle_ticket_impl.qnt` | here |
|---|---|
| `phase`, where `"None"` is a ticket that is over | `Phase` |
| `carries` | `carries` |
| `accepted`, `refused` | `answered` |
| `serves`, and `false` for `refuses` | `serves` |
| `started` | `started` |
| `gone` | `gone` |
| `runsOnItsOfferer`, and a ticket on a thread that hands tasks over (#1229) | `leavesToCaller` |
| a walk of `accepts`, `refuses`, `starts` and `losesTheTicket` for one ticket | `after` |
-/

namespace PoolTicketPhase.Spec

/-- `phase`: where a ticket stands. -/
inductive Phase where
  | offered
  | startedEarly
  | leftEarly
  | waiting
  | over
  deriving DecidableEq, Repr

/-- What can happen to a ticket. -/
inductive Event where
  | accept
  | refuse
  | start
  | lose
  deriving DecidableEq, Repr

/-- `carries`: whether another call may rely on the ticket. -/
def carries (p : Phase) : Bool := decide (p = .waiting)

/-- `accepted` and `refused`: the phase after the answer of the pool. -/
def answered (p : Phase) (accepted : Bool) : Phase :=
  if p = .waiting then .waiting
  else if p = .offered ∧ accepted = true then .waiting
  else .over

/-- `serves`: whether the ticket does the work of the call that offers it. -/
def serves (p : Phase) (accepted : Bool) : Bool :=
  decide (accepted = true ∧ (p = .offered ∨ p = .startedEarly))

/-- `started`: the phase after a thread of the pool has started the ticket. -/
def started (p : Phase) : Phase :=
  if p = .offered then .startedEarly
  else if p = .startedEarly ∨ p = .leftEarly then p
  else .over

/-- `gone`: the phase after the ticket has gone without a settle. -/
def gone (p : Phase) : Phase :=
  if p = .offered then .leftEarly
  else if p = .startedEarly ∨ p = .leftEarly then p
  else .over

/-- Whether a ticket that runs now settles nothing: it runs inside the offer that is still open, or
on a thread that hands tasks over. -/
def leavesToCaller (p : Phase) (byOfferer whileHanding : Bool) : Bool :=
  decide (whileHanding = true ∨ (byOfferer = true ∧ p = .offered))

/-- One step of a ticket. -/
def step (p : Phase) : Event → Phase
  | .accept => answered p true
  | .refuse => answered p false
  | .start => started p
  | .lose => gone p

/-- The phase once all the events have happened, one after the other. -/
def after : Phase → List Event → Phase
  | p, [] => p
  | p, e :: es => after (step p e) es

end PoolTicketPhase.Spec
