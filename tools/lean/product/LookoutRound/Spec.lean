/-
How long a round of the lookout of the Tokio executor lasts (#3321).

Pekko has no such thread, and the action `rescue` of
`crates/actor/adaptor-tokio/specs/impl/tokio_dispatcher_impl.qnt` says that the lookout wakes a
thread, not when. So the statements here are about time alone: each holder, which is the lookout or
one of its wake-ups that has not run yet, adds the base time to the round, up to the largest time
that a number of `bits` bits can say.
-/

namespace LookoutRound.Spec

/-- The time of a round with `holders`, before any limit: each holder adds `base`. -/
def fullRound (base : Nat) : Nat → Nat
  | 0 => 0
  | holders + 1 => fullRound base holders + base

/-- The largest time that `bits` bits can say. -/
def longest (bits : Nat) : Nat := 2 ^ bits - 1

/-- A round lasts its full time if that can be said, and the largest time otherwise. -/
def Lasts (bits base holders millis : Nat) : Prop :=
  (fullRound base holders ≤ longest bits → millis = fullRound base holders) ∧
    (longest bits < fullRound base holders → millis = longest bits)

end LookoutRound.Spec
