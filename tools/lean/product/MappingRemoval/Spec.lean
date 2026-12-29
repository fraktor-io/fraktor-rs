import Mathlib.Data.Finset.Card

/-! The effect on one entry of `withoutMapping` and `withoutValue` in
`crates/actor/kernel/specs/interface/typed_multi_map_contract.qnt`.
Pekko v2.0.0, `actor/src/main/scala/org/apache/pekko/util/TypedMultiMap.scala:71-77,87-100`. -/

namespace MappingRemoval.Spec

/-- Only the singleton containing the requested value loses its key.
A present empty set and an absent entry are distinct. -/
def withoutValue {α : Type} [DecidableEq α] (entry : Option (Finset α)) (value : α) :
    Option (Finset α) :=
  if entry = some {value} then none else entry.map (·.erase value)

/-- A mapping requires a nonempty set, even if the membership bit is set. -/
def HasMapping (entry : Option (Nat × Bool)) : Prop :=
  ∃ size, entry = some (size, true) ∧ 0 < size

/-- The cardinality after subtracting the requested singleton. -/
def remaining : Option (Nat × Bool) → Nat
  | none => 0
  | some (size, found) => size - found.toNat

end MappingRemoval.Spec
