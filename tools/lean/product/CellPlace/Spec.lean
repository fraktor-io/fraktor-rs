/-
Whether an actor lives once its mailbox closes, translated from the Quint model
`crates/actor/kernel/specs/impl/actor_liveness_impl.qnt` (#3870). The model follows `isTerminated`
of Pekko v2.0.0 (`actor/dungeon/Dispatch.scala:71`) and the end of an actor
(`actor/dungeon/FaultHandling.scala:247-276`).

What is translated:

| `actor_liveness_impl.qnt` | here |
|---|---|
| `Parked`, `Over`, and every place of `isInARun` | `Holder` |
| `at` and `mailboxClosed` of `Actor` | `Actor` |
| `isInARun` | `Actor.isInARun` |
| `isLive` | `Actor.IsLive` |
| `cutsOff` | `Actor.cutsOff` |
| `closes`, and `goesOn` with a closed mailbox | `Actor.endsItsRun` |

The model tells the places inside a run apart, because the actor's code runs in some of them. The
answer does not depend on which one it is, so they are one here. `Told` is `over` as well: no run
gets the actor any more.
-/

namespace CellPlace.Spec

/-- Who has the actor. -/
inductive Holder where
  | mailbox
  | run
  | nobody
  deriving DecidableEq, Repr

/-- What the answer to the question depends on. -/
structure Actor where
  holder : Holder
  mailboxClosed : Bool
  deriving DecidableEq, Repr

/-- `isInARun`: a run has the actor, and has not ended it. -/
def Actor.isInARun (a : Actor) : Prop := a.holder = .run

/-- `isLive`: the mailbox is open (`Dispatch.scala:71`), or a run still has the actor. -/
def Actor.IsLive (a : Actor) : Prop := a.mailboxClosed = false ∨ a.isInARun

/-- `cutsOff`: somebody else closes the mailbox. An actor in its mailbox is over; one in a run stays
there. -/
def Actor.cutsOff (a : Actor) : Actor :=
  { holder := if a.holder = .mailbox then .nobody else a.holder, mailboxClosed := true }

/-- The run ends the actor that it has: it closes the mailbox (`closes`,
`FaultHandling.scala:261`), or finds it closed (`goesOn`). -/
def Actor.endsItsRun (a : Actor) : Actor :=
  if a.holder = .run then { holder := .nobody, mailboxClosed := true } else a

end CellPlace.Spec
