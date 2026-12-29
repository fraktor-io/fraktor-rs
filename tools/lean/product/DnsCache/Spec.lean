import Aeneas
/-
The deadlines of cached DNS answers, translated from the Quint contract
`crates/actor/kernel/specs/interface/simple_dns_cache_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. Every definition has the name it has there. Times are integers here, so no sum wraps around.
-/

namespace DnsCache.Spec

/-- `Policy`: how long an answer is kept (`io/SimpleDnsCache.scala:98-102`). -/
inductive Policy where
  | never
  | forever
  | ttl (millis : Int)

/-- `FOREVER_UNTIL`: `Long.MaxValue` (`io/SimpleDnsCache.scala:99`). -/
def foreverUntil : Int := 9223372036854775807

/-- The least `Long`. -/
def leastTime : Int := -9223372036854775808

/-- `deadline`: when an answer that is put at `now` ends (`io/SimpleDnsCache.scala:98-102`). -/
def deadline (policy : Policy) (now : Int) : Int :=
  match policy with
  | .never => now - 1
  | .forever => foreverUntil
  | .ttl millis => now + millis

/-- `isValid`: an answer ends at its deadline (`io/SimpleDnsCache.scala:123`). -/
def isValid (until' now : Int) : Prop := now < until'

/-- The nearest `Long`. -/
def nearestTime (time : Int) : Int := max leastTime (min foreverUntil time)

end DnsCache.Spec
