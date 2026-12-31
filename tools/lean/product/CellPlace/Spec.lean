/-
Whether an actor lives once its mailbox closes, translated from the Quint model
`crates/actor/kernel/specs/impl/actor_liveness_impl.qnt` (#3870). The model follows `isTerminated`
of Pekko v2.0.0 (`actor/dungeon/Dispatch.scala:71`) and the end of an actor
(`actor/dungeon/FaultHandling.scala:247-276`).

What is translated:

| `actor_liveness_impl.qnt` | here |
|---|---|
| `Parked`, `Over`, and every place of `isInARun` | `Holder` |
| `at`, `mailboxClosed` and `givenUp` of `Actor` | `Actor` |
| `isInARun` | `Actor.isInARun` |
| `isLive` | `Actor.IsLive` |
| `cutsOff` | `Actor.cutsOff` |
| `givesUpStart` | `Actor.givesUpStart` |
| `closes`, and `goesOn` with a closed mailbox | `Actor.endsItsRun` |

The model tells the places inside a run apart, because the actor's code runs in some of them. The
answer does not depend on which one it is, so they are one here. `Told` is `over` as well: no run
gets the actor any more. An actor whose start was given up in a run stays with that run, as in the
model.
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
  givenUp : Bool
  deriving DecidableEq, Repr

/-- `isInARun`: a run has the actor, and has not ended it. -/
def Actor.isInARun (a : Actor) : Prop := a.holder = .run

/-- `isLive`: the mailbox is open (`Dispatch.scala:71`), or a run still has the actor and nobody has
told of its end. -/
def Actor.IsLive (a : Actor) : Prop :=
  a.mailboxClosed = false ∨ (a.isInARun ∧ a.givenUp = false)

/-- Who has the actor after somebody else than its run has closed the mailbox. An actor in its
mailbox is over; one in a run stays there. -/
def Actor.holderAfterClose (a : Actor) : Holder :=
  if a.holder = .mailbox then .nobody else a.holder

/-- `cutsOff`: a forced end closes the mailbox, and nobody is told. -/
def Actor.cutsOff (a : Actor) : Actor :=
  { a with holder := a.holderAfterClose, mailboxClosed := true }

/-- `givesUpStart`: the creator closes the mailbox and tells of the end. -/
def Actor.givesUpStart (a : Actor) : Actor :=
  { holder := a.holderAfterClose, mailboxClosed := true, givenUp := true }

/-- The run ends the actor that it has: it closes the mailbox (`closes`,
`FaultHandling.scala:261`), or finds it closed (`goesOn`). -/
def Actor.endsItsRun (a : Actor) : Actor :=
  if a.holder = .run then { a with holder := .nobody, mailboxClosed := true } else a

end CellPlace.Spec
