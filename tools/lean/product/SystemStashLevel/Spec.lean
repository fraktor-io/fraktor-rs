/-
Which system messages an actor sets aside, translated from the Quint model
`crates/actor/kernel/specs/impl/actor_termination_impl.qnt` (#115), in its mode without a broken
rule. The model follows `ActorCell.systemInvoke` of Pekko v2.0.0 (`ActorCell.scala:490-555`).

What is translated:

| `actor_termination_impl.qnt` | Pekko | here |
|---|---|---|
| the states 0, 1 and 2 | `ActorCell.scala:405-407` | `State`, `State.code` |
| `stateOf` | `calculateState`, `ActorCell.scala:501-504` | `stateOf` |
| `Sys` | `sysmsg/SystemMessage.scala:222-287` | `Kind` |
| `isFailed` | `StashWhenFailed`, `sysmsg/SystemMessage.scala:274-277` | `StashWhenFailed` |
| `waitsForChildren` | `StashWhenWaitingForChildren`, `sysmsg/SystemMessage.scala:231-242`, `:274-277` | `StashWhenWaitingForChildren` |
| `shouldStash` | `shouldStash`, `ActorCell.scala:515-520` | `ShouldStash` |
| `stateOf(md, a) < before` | `newState < currentState`, `ActorCell.scala:548` | `State.code` compared |
-/

namespace SystemStashLevel.Spec

/-- The kinds of system message (`sysmsg/SystemMessage.scala:222-287`). -/
inductive Kind where
  | create
  | suspend
  | resume
  | recreate
  | failed
  | terminate
  | supervise
  | watch
  | unwatch
  | deathWatchNotification
  deriving DecidableEq, Repr

/-- The states of `systemInvoke` (`ActorCell.scala:405-407`). -/
inductive State where
  | defaultState
  | suspendedState
  | suspendedWaitForChildrenState
  deriving DecidableEq, Repr

/-- The number that Pekko gives each state, by which it compares them. -/
def State.code : State → Nat
  | .defaultState => 0
  | .suspendedState => 1
  | .suspendedWaitForChildrenState => 2

/-- `stateOf`: a wait for children goes before a suspend (`ActorCell.scala:501-504`). -/
def stateOf (waitsForChildren : Bool) (suspended : Bool) : State :=
  if waitsForChildren then .suspendedWaitForChildrenState
  else if suspended then .suspendedState
  else .defaultState

/-- The kinds that extend `StashWhenFailed`. -/
def StashWhenFailed (kind : Kind) : Prop := kind ∈ [Kind.failed]

/-- The kinds that extend `StashWhenWaitingForChildren`. -/
def StashWhenWaitingForChildren (kind : Kind) : Prop :=
  kind ∈ [Kind.recreate, Kind.suspend, Kind.resume, Kind.failed]

/-- `shouldStash`: each state asks for its own marker (`ActorCell.scala:515-520`). -/
def ShouldStash (state : State) (kind : Kind) : Prop :=
  (state = .suspendedState ∧ StashWhenFailed kind) ∨
    (state = .suspendedWaitForChildrenState ∧ StashWhenWaitingForChildren kind)

end SystemStashLevel.Spec
