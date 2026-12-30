import Aeneas
/-
The ids of the enhanced double hash, translated from the Quint contract
`crates/actor/adaptor-std/specs/interface/dns_id_generator_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. The lines below are those of `io/dns/IdGenerator.scala`. A Scala `Long` counts modulo 2^64
and a `Short` modulo 2^16, so the numbers here are integers that are brought to the signed range.
-/

namespace DnsIdGenerator.Spec

/-- The `Long` that an integer wraps around to. -/
def long (number : Int) : Int := Int.bmod number (2 ^ 64)

/-- The `Short` that an integer wraps around to. -/
def short (number : Int) : Int := Int.bmod number (2 ^ 16)

/-- The three variables of the generator (`:78-80`). -/
structure Numbers where
  index : Int
  increment : Int
  count : Int

/-- `seeded` (`:78-80`). -/
def seeded (index increment : Int) : Numbers := { index, increment, count := 1 }

/-- `withDraw`: the index moves by the old increment, and the increment by the old count (`:84-91`). -/
def moved (numbers : Numbers) : Numbers :=
  { index := long (numbers.index - numbers.increment)
    increment := long (numbers.increment - numbers.count)
    count := long (numbers.count + 1) }

/-- The sum of the first numbers from one on: what the counter has taken off the increment. -/
def triangular : Nat → Int
  | 0 => 0
  | draws + 1 => triangular draws + (draws + 1)

/-- The sum of the first triangular numbers: "a tetrahedral number additional term" (`:86-87`). -/
def tetrahedral : Nat → Int
  | 0 => 0
  | draws + 1 => tetrahedral draws + triangular draws

end DnsIdGenerator.Spec
