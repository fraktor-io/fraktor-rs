/-
What the parent of `/`, the bubble walker, does about a system message, translated from the Quint
model `crates/actor/bundle/specs/bubble_walker.qnt` (#2688). The model follows
`theOneWhoWalksTheBubblesOfSpaceTime` of Pekko v2.0.0 (`ActorRefProvider.scala:455-494`).

What is translated:

| `bubble_walker.qnt` | here |
|---|---|
| `Kind` | `Kind` |
| `Walker` | `Walker` |
| `Action` | `Action` |
| `receive` | `receive` |
| `now.walker == Walking` | `isWalking` |
| a walk of `failRoot`, `sendSystemMessage` and the end of `/` | `after` |
-/

namespace BubbleWalker.Spec

/-- `Kind`: the system messages. -/
inductive Kind where
  | create
  | suspend
  | resume
  | recreate
  | terminate
  | supervise
  | watch
  | unwatch
  | failed
  | deathWatchNotification
  deriving DecidableEq, Repr

/-- `Walker`: `causeOfTermination` is open, kept by the end of `/`, or broken by its failure. -/
inductive Walker where
  | walking
  | rootEnded
  | rootFailed
  deriving DecidableEq, Repr

/-- `Action`: what the walker does about a message. -/
inductive Action where
  | ignore
  | completeTermination
  | stopRoot
  | reportUnexpected
  deriving DecidableEq, Repr

/-- `receive`: the next state of the walker, and what it does (`ActorRefProvider.scala:483-493`). -/
def receive (walker : Walker) (kind : Kind) : Walker × Action :=
  match walker with
  | .walking =>
    match kind with
    | .failed => (.rootFailed, .stopRoot)
    | .deathWatchNotification => (.rootEnded, .completeTermination)
    | .supervise => (.walking, .ignore)
    | .create | .suspend | .resume | .recreate | .terminate | .watch | .unwatch =>
      (.walking, .reportUnexpected)
  | .rootEnded => (.rootEnded, .ignore)
  | .rootFailed => (.rootFailed, .ignore)

/-- Whether `/` has neither ended nor failed (`isWalking`, `ActorRefProvider.scala:462`). -/
def isWalking : Walker → Bool
  | .walking => true
  | .rootEnded => false
  | .rootFailed => false

/-- The walker once it has taken the messages, one after the other. -/
def after : Walker → List Kind → Walker
  | walker, [] => walker
  | walker, kind :: kinds => after (receive walker kind).1 kinds

end BubbleWalker.Spec
