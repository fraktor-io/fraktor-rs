/-!
The rules of `crates/persistence/kernel/specs/interface/persistence_write_failure_contract.qnt` for a failed write,
for every policy, every minimum and maximum, and every number of restarts. The Quint model fixes the
minimum at 2 and the maximum at 3.

A delay is a number of nanoseconds. The minimum is `lo` and the maximum is `hi`.
-/

namespace JournalFailureRestart.Spec

/-- `Actor.policy` and `Actor.maxRestarts`. `none` as a limit is `maxRestarts == 0` in Quint. -/
inductive Policy where
  | stop
  | restart (lo hi : Nat) (limit : Option Nat)

/-- `mayRestart(a)`. -/
def MayRestart (policy : Policy) (restarts : Nat) (stopRequested : Bool) : Prop :=
  match policy with
  | .stop => False
  | .restart _ _ limit => stopRequested = false ∧ ∀ m, limit = some m → restarts < m

/-- `nextDelay(a)`, where `previous` is the delay of the restart before this one. -/
def nextDelay (lo hi restarts previous : Nat) : Nat :=
  if restarts = 0 then lo else if 2 * previous > hi then hi else 2 * previous

/-- The delay that `nextDelay` gives after `restarts` restarts in a row. -/
def delayAfter (lo hi : Nat) : Nat → Nat
  | 0 => nextDelay lo hi 0 0
  | n + 1 => nextDelay lo hi (n + 1) (delayAfter lo hi n)

end JournalFailureRestart.Spec
