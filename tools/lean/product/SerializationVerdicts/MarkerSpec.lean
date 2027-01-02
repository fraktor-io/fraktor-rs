import Mathlib.Logic.Relation

/-!
When a concrete type can be registered as a subtype of a marker.

Pekko v2.0.0 has no such registry. `actor/src/main/scala/org/apache/pekko/actor/dungeon/Dispatch.scala:190`
tests the marker with a type pattern, and Scala itself sees to it that a name is one class, that a
trait is not a concrete class, and that no class inherits from itself. The rules below ask the same
of a registry of names. They speak of the registry after the registration and not of the facts that
the Rust function gets.
-/

namespace SerializationVerdicts.MarkerSpec

variable {Name TypeId Class : Type}

/-- The names that are registered, each with its concrete type, or without one when it is abstract. -/
abbrev Names (Name TypeId : Type) := Name → Option (Option TypeId)

/-- Every name that was registered is what it was. -/
def Keeps (before after : Names Name TypeId) : Prop :=
  ∀ label owner, before label = some owner → after label = some owner

/-- Some registry keeps every name, and in it `label` is `type` and `marker` is abstract. -/
def NamesAllow (before : Names Name TypeId) (label marker : Name) (type : TypeId) : Prop :=
  ∃ after, Keeps before after ∧ after label = some (some type) ∧ after marker = some none

/-- The direct supertypes once `child` is declared a subtype of `parent` as well. -/
def Declared (inherits : Class → Class → Prop) (child parent : Class) (a b : Class) : Prop :=
  inherits a b ∨ (a = child ∧ b = parent)

/-- With `marked` declared a subtype of `marker`, the marker is a subtype of `marked` as well. -/
def ClosesCycle (inherits : Class → Class → Prop) (marked marker : Class) : Prop :=
  Relation.ReflTransGen (Declared inherits marked marker) marker marked

/-- What can be in the way, in the order in which it is reported. -/
inductive Conflict where
  | markerName
  | takenName
  | concreteMarker
  | cycle

def Conflict.rank : Conflict → Nat
  | .markerName => 0
  | .takenName => 1
  | .concreteMarker => 2
  | .cycle => 3

/-- What each conflict says of the registry. -/
def Holds (before : Names Name TypeId) (inherits : Class → Class → Prop) (label marker : Name)
    (type : TypeId) (marked markerClass : Class) : Conflict → Prop
  | .markerName => label = marker
  | .takenName => ∃ owner, before label = some owner ∧ owner ≠ some type
  | .concreteMarker => ∃ other, before marker = some (some other)
  | .cycle => ClosesCycle inherits marked markerClass

end SerializationVerdicts.MarkerSpec
