/-! The heartbeat interval of a lease, translated from
`crates/coordination/bundle/specs/interface/lease_contract.qnt` (#884). All values are
nanoseconds.

| `lease_contract.qnt` | here |
|---|---|
| `LEAST_DERIVED_INTERVAL` | `leastDerivedInterval` |
| `derivedInterval` | `derivedInterval` |
| `EmptyText`, `Every` of `intervalFor` | `chosen` |
| `timeoutsOf`: `Timeouts` or `HalfOrMore` | `accepted` |

`IntervalOmitted` is left out: the default section gives its value before the rule runs.
The lines of Pekko v2.0.0 are those of
`coordination/src/main/scala/org/apache/pekko/coordination/lease/TimeoutSettings.scala`.
-/

namespace LeaseHeartbeat.Spec

/-- `LEAST_DERIVED_INTERVAL`: `5.seconds`, `TimeoutSettings.scala:26`. -/
def leastDerivedInterval : Nat := 5000000000

/-- `derivedInterval`: `(heartBeatTimeout / 10).max(5.seconds)`, `TimeoutSettings.scala:26`. -/
def derivedInterval (timeout : Nat) : Nat := max (timeout / 10) leastDerivedInterval

/-- `intervalFor`: the empty string is `none`, `TimeoutSettings.scala:24-28`. -/
def chosen (timeout : Nat) : Option Nat → Nat
  | none => derivedInterval timeout
  | some interval => interval

/-- `timeoutsOf`: `require(heartBeatInterval < (heartBeatTimeout / 2))`,
`TimeoutSettings.scala:29`. `none` is the refusal `HalfOrMore`. -/
def accepted (timeout : Nat) (configured : Option Nat) : Option Nat :=
  if chosen timeout configured < timeout / 2 then some (chosen timeout configured) else none

end LeaseHeartbeat.Spec
