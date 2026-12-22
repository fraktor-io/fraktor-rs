/-! The scheduling decisions of the fork-join executor, translated from
`crates/actor/adaptor-std/specs/std_fork_join_executor.qnt` (#118).

What is translated:

| `std_fork_join_executor.qnt` | here |
|---|---|
| `cap` | `cap` |
| `wakesPeer` | `wakesPeer` |
| `prefersLocal` | `prefersLocal` |
| `nextStreak` | `nextStreak` |
| `streak`, `bypassed` of a worker, and what `taken` does to them | `Counters`, `Claim`, `claim` |
| `boundedWait` | `BoundedWait` |
| `coalesced` | `signals_stay_coalesced` in `Proofs` |
-/

namespace ForkJoinDecision.Spec

/-- `cap`: the most local claims in a row while other work waits. -/
def cap : Nat := 3

/-- `wakesPeer`. -/
def wakesPeer (pending asleep signalled : Nat) : Bool :=
  decide (pending > 0) && decide (asleep > 0) && decide (signalled = 0)

/-- `prefersLocal`. -/
def prefersLocal (own foreign streak : Nat) : Bool :=
  decide (own > 0) && (decide (foreign = 0) || decide (streak < cap))

/-- `nextStreak`. -/
def nextStreak (streak : Nat) (fromLocal : Bool) : Nat :=
  if fromLocal = false then 0 else if streak < cap then streak + 1 else cap

/-- What a worker carries from one claim to the next. -/
structure Counters where
  streak : Nat
  bypassed : Nat

/-- The queue lengths a worker finds when it claims. -/
structure Claim where
  own : Nat
  foreign : Nat

/-- The counters after one claim, as in `taken`: `bypassed` counts the local
claims in a row that passed over waiting foreign work. -/
def claim (c : Counters) (q : Claim) : Counters :=
  let fromLocal := prefersLocal q.own q.foreign c.streak
  { streak := nextStreak c.streak fromLocal,
    bypassed := if fromLocal && decide (q.foreign > 0) then c.bypassed + 1 else 0 }

/-- `boundedWait` for one worker. -/
def BoundedWait (c : Counters) : Prop := c.bypassed ≤ cap

end ForkJoinDecision.Spec
