import HeavyQueueGuard
/-
The score and the scan step of a smallest-mailbox router, translated from the Quint model
`crates/fraktor-actor/specs/smallest_mailbox_routing.qnt` (#2671), which is checked by Quint Verify
and replayed against the Rust code by `crates/fraktor-actor/tests/smallest_mailbox_routing_mbt_test.rs`.
The model names Pekko v2.0.0 `routing/SmallestMailbox.scala:64-93` and the dead-letter mailbox of a
stopped actor (`dispatch/AbstractDispatcher.scala:282`, `dispatch/Mailboxes.scala:54-61`).

The model's `Big` stands for `Long.MaxValue`; here it is `i64::MAX`.

What is translated:

| `smallest_mailbox_routing.qnt`     | here         |
|------------------------------------|--------------|
| `Load`                             | `Load`       |
| `score(l, deep)`                   | `score`      |
| `Scan`                             | `Scan`       |
| the body of the fold in `scan`     | `offer`      |
| `scan(ls, deep, "none", start)`    | `pass`       |
| `proposal(ls, "none")`             | `proposal`   |
| `firstZero(ls)`                    | `firstZero`  |
| `zeroFirst`                        | `ZeroFirst`  |
| `lowestScore`                      | `LowestScore`|
-/

namespace SmallestMailbox.Spec

/-- `Long.MaxValue`, the model's `Big`. -/
def big : Int := 9223372036854775807

/-- The model's `Load`. A closed mailbox may still be suspended: fraktor closes a stopped
actor's mailbox in place, with the suspend count it had. -/
structure Load where
  closed : Bool
  suspended : Bool
  processing : Bool
  queued : Nat
  deriving DecidableEq, Repr

/-- The load `getD` reads past the end of a list; the model's lists are never read there. -/
def noLoad : Load := ⟨false, false, false, 0⟩

/-- `score(l, deep)`: a closed mailbox reads as the empty dead-letter mailbox before its suspend
count is looked at. -/
def score (l : Load) (deep : Bool) : Int :=
  if l.closed then 0
  else if l.suspended then big - 1
  else (if l.processing then 1 else 0)
    + (if l.queued = 0 then 0 else if deep then (l.queued : Int) else big - 3)

/-- The model's `Scan`. -/
structure Scan where
  pick : Int
  score : Int
  hit : Bool
  deriving DecidableEq, Repr

/-- The scan before the first routee: `{ pick: -1, score: Big, hit: false }`. -/
def start : Scan := { pick := -1, score := big, hit := false }

/-- The body of the fold in `scan`: offer the routee at `i` with score `s`. -/
def offer (acc : Scan) (i : Nat) (s : Int) : Scan :=
  if acc.hit then acc
  else if s = 0 then { pick := i, score := 0, hit := true }
  else if s ≥ acc.score then acc
  else { pick := i, score := s, hit := false }

/-- `scan(ls, deep, "none", start)`: one pass in routee order. -/
def pass (ls : List Load) (deep : Bool) (acc : Scan) : Scan :=
  (List.range ls.length).foldl (fun acc i => offer acc i (score (ls.getD i noLoad) deep)) acc

/-- `proposal(ls, "none")`: the second pass starts from the first pass's proposal. -/
def proposal (ls : List Load) : Scan :=
  let first := pass ls false start
  if first.hit then first else pass ls true first

/-- `firstZero(ls)`: the first routee whose first-pass score is 0, or -1. -/
def firstZero (ls : List Load) : Int :=
  (List.range ls.length).foldl
    (fun found i => if found < 0 ∧ score (ls.getD i noLoad) false = 0 then i else found) (-1)

/-- `zeroFirst` for a send that picks `pick` from `ls`. -/
def ZeroFirst (ls : List Load) (pick : Int) : Prop :=
  firstZero ls < 0 ∨ pick = firstZero ls

/-- `lowestScore` for a send that picks `pick` from `ls` without falling back. -/
def LowestScore (ls : List Load) (pick : Nat) : Prop :=
  0 ≤ firstZero ls ∨
    (pick < ls.length ∧
      ∀ i, i < ls.length →
        score (ls.getD pick noLoad) true ≤ score (ls.getD i noLoad) true)

end SmallestMailbox.Spec
