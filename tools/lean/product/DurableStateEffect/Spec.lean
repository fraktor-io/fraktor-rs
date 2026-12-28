/-
What an effect of a durable state command handler does, translated from
`crates/persistence-typed/kernel/specs/interface/durable_state_behavior_contract.qnt` (#950):

| `.qnt` | here |
|---|---|
| `write`, `delete`, `beginWrite` (`written`) | `Call`, `call` |
| `arrive` (`settle` keeps a command in `held`) | `Fate`, `fate` |
| `confirmed` (`stopped` or `settle`) | `Next`, `applySideEffect`, `applySideEffects` |

The contract cites Pekko v2.0.0 for them. The paths are below
`persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/state/internal/`:
`EffectImpl.scala:70-92`, `Running.scala:200-263,374-407`, `StashManagement.scala:98-105`.
The contract has no unhandled command. `Running.scala:251-255` is the source of that case.
-/

namespace DurableStateEffect.Spec

/-- The effects without side effects (`EffectImpl.scala:70-92`). -/
inductive Primary (S : Type _) where
  | persist (state : S)
  | delete
  | none
  | unhandled
  | stash

/-- What the actor asks the store for. -/
inductive Call (S : Type _) where
  | upsert (state : S)
  | delete

/-- Where the command goes. -/
inductive Fate where
  | used
  | eventStream
  | userStash

/-- `handlePersist` and `handleDelete` are the only ones that reach the store. -/
def call {S : Type _} : Primary S → Option (Call S)
  | .persist state => some (.upsert state)
  | .delete => some .delete
  | _ => Option.none

/-- `Unhandled` publishes the command, and `Stash` keeps it. -/
def fate {S : Type _} : Primary S → Fate
  | .unhandled => .eventStream
  | .stash => .userStash
  | _ => .used

/-- The side effects (`SideEffect.scala:27-58`). A reply is a callback. -/
inductive Step where
  | callback
  | unstashAll
  | stop
  deriving DecidableEq

/-- The behavior that `applySideEffects` returns, without the poison pill. -/
inductive Next where
  | handlingCommands
  | stopped
  deriving DecidableEq

/-- `applySideEffect`: only a stop replaces the behavior (`Running.scala:391-407`). -/
def applySideEffect (behavior : Next) : Step → Next
  | .stop => .stopped
  | .unstashAll | .callback => behavior

/-- `applySideEffects`: one step after the other (`Running.scala:374-389`). -/
def applySideEffects (steps : List Step) : Next :=
  steps.foldl applySideEffect .handlingCommands

end DurableStateEffect.Spec
