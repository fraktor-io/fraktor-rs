/-
What a state-sourced aggregate does, translated from
`crates/persistence-typed/kernel/specs/interface/state_sourced_effector_contract.qnt` (#948):

| `.qnt` | here |
|---|---|
| `Phase` (`WaitingPermit`, `Loading` and `Writing` keep commands waiting) | `Wait` |
| `admit` | `verdict` |
| `admitQuestion` | `questionVerdict` |
| `persist`, `delete` (`proposed`) | `proposal` |

The contract cites Pekko v2.0.0 for them. The paths are below
`persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/`:
`StashManagement.scala:54-72`, `RequestingRecoveryPermit.scala:59-66`, `Recovering.scala:89-103`,
`Running.scala:116-118,204-226,299-301,310-319`.

The contract has no last revision. A revision here has 64 bits, so no write follows the last one.
-/

namespace StateSourcedEffector.Spec

/-- What the actor does with a command that arrives. -/
inductive Verdict where
  | handle
  | stash
  | overflow
  | refuse
  | gone
  deriving DecidableEq

/-- Whether an actor takes commands at once, keeps them waiting, or has stopped. -/
inductive Wait where
  | handling
  | busy
  | stopped
  deriving DecidableEq

/-- `admit`: a busy actor refuses commands after a poison pill, and else stashes what fits. -/
def verdict (wait : Wait) (stopping : Prop) [Decidable stopping] (waiting capacity : Nat) :
    Verdict :=
  match wait with
  | .handling => .handle
  | .stopped => .gone
  | .busy => if stopping then .refuse else if waiting < capacity then .stash else .overflow

/-- `admitQuestion`: a poison pill refuses a question only where the actor has no permit. Everywhere
else a busy actor stashes what fits. -/
def questionVerdict (wait : Wait) (withoutPermit stopping : Prop) [Decidable withoutPermit]
    [Decidable stopping] (waiting capacity : Nat) : Verdict :=
  match wait with
  | .handling => .handle
  | .stopped => .gone
  | .busy =>
    if withoutPermit ∧ stopping then .refuse else if waiting < capacity then .stash else .overflow

/-- `persist` and `delete`: the open write names the revision after the confirmed one. -/
def proposal (revision : Nat) : Option Nat :=
  if revision + 1 < 2 ^ 64 then some (revision + 1) else none

end StateSourcedEffector.Spec
