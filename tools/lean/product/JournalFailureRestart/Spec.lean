/-!
The rules of Apache Pekko v2.0.0 for a restart after a failed write, for every policy, every minimum
and maximum, and every number of restarts:
- a classic persistent actor stops (`persistence/src/main/scala/org/apache/pekko/persistence/Eventsourced.scala:901-908`);
- a restart needs a count below the maximum number of restarts
  (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:337-355`);
- each delay is twice the one before, up to the maximum (`Supervision.scala:189-201`). The random
  factor is left out.

A delay is a number of nanoseconds. The minimum is `lo` and the maximum is `hi`.
-/

namespace JournalFailureRestart.Spec

/-- What follows a failed write. `none` as a limit is `maxRestarts == -1` in Pekko. -/
inductive Policy where
  | stop
  | restart (lo hi : Nat) (limit : Option Nat)

/-- Whether a failed write leads to a restart (`Supervision.scala:337-355`). -/
def MayRestart (policy : Policy) (restarts : Nat) (stopRequested : Bool) : Prop :=
  match policy with
  | .stop => False
  | .restart _ _ limit => stopRequested = false ∧ ∀ m, limit = some m → restarts < m

/-- The next delay (`Supervision.scala:189-201`), where `previous` is the delay of the restart before this one. -/
def nextDelay (lo hi restarts previous : Nat) : Nat :=
  if restarts = 0 then lo else if 2 * previous > hi then hi else 2 * previous

/-- The delay that `nextDelay` gives after `restarts` restarts in a row. -/
def delayAfter (lo hi : Nat) : Nat → Nat
  | 0 => nextDelay lo hi 0 0
  | n + 1 => nextDelay lo hi (n + 1) (delayAfter lo hi n)

end JournalFailureRestart.Spec
