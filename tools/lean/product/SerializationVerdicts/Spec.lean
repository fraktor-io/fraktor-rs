namespace SerializationVerdicts.Spec

/-- An identifier is free, already names this instance, or names a different instance. -/
inductive Verdict where
  | insert
  | alreadySame
  | conflict
  deriving DecidableEq

/-- Q1 `idVerdict`; absence represents its initial unclaimed slot. -/
def idVerdict (current : Option Nat) (candidate : Nat) : Verdict :=
  match current with
  | none => .insert
  | some owner => if owner = candidate then .alreadySame else .conflict

/-- Q1 `registerSerializer` changes the owner only for a new claim. -/
def nextOwner (verdict : Verdict) (current : Option Nat) (candidate : Nat) : Option Nat :=
  match verdict with
  | .insert => some candidate
  | .alreadySame | .conflict => current

/-!
The rules below are those of `crates/actor/kernel/specs/interface/serialization_bindings_contract.qnt`.
Lines are of Pekko v2.0.0, `actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala`.
A row is a bound class with its serializer, and `above c d` is `c.isAssignableFrom(d)`.
-/

section Lookup

variable {Class Serializer : Type} [DecidableEq Serializer]

/-- `forall(_._1.isAssignableFrom(possibility._1))` of `:312`, for the first of the rows. -/
def allAboveFirst (above : Class → Class → Bool) : List (Class × Serializer) → Bool
  | [] => false
  | first :: rest => (first :: rest).all (fun row => above row.1 first.1)

/-- `forall(_._2 == possibility._2)` of `:313`, for the first of the rows. -/
def allSameSerializer : List (Class × Serializer) → Bool
  | [] => false
  | first :: rest => (first :: rest).all (fun row => decide (row.2 = first.2))

/-- `unique` of `:309-314`. -/
def unique (above : Class → Class → Bool) (rows : List (Class × Serializer)) : Bool :=
  rows.length == 1 || allAboveFirst above rows || allSameSerializer rows

/-- What the search of `:317-348` comes to; `several` is the warning of `:339-344`. -/
inductive Lookup (Serializer : Type) where
  | noBinding
  | onlyJava
  | found (serializer : Serializer) (several : Bool)

/-- The search of `:317-348` in the rows that cover the class. -/
def lookup (above : Class → Class → Bool) (java : Serializer → Bool)
    (rows : List (Class × Serializer)) : Lookup Serializer :=
  match rows with
  | [] => .noBinding
  | first :: rest =>
    if unique above (first :: rest) then .found first.2 false
    else
      match (first :: rest).filter (fun row => !java row.2) with
      | [] => .onlyJava
      | other :: others => .found other.2 (!unique above (other :: others))

end Lookup

/-- `shouldWarnAboutJavaSerializer` of `:587-600`: no setting and no property of the class exempts it. -/
def JavaIsDue (usage noVerification java exemptName marked : Bool) : Prop :=
  usage = true ∧ java = true ∧ exemptName = false ∧ ¬(noVerification = false ∧ marked = true)

/-- `warnUnexpectedNonPekkoSerializer` of `:484-495`. -/
def ForeignIsDue (pekkoClass pekkoSerializer : Bool) : Prop :=
  pekkoClass = true ∧ pekkoSerializer = false

/-!
The rule below is that of `isExempt` and `staysLocal` in
`crates/actor/kernel/specs/interface/serialize_messages_verification_contract.qnt`.
-/

/-- A message is written and read back when it lacks the marker and an exempt name
(`actor/dungeon/Dispatch.scala:189-193`), and its serializer is not a disabled Java serializer that
`shouldWarnAboutJavaSerializer` says nothing about (`:211-213`).
A `Set` of prefixes exempts a name when one of them starts it. -/
def IsWrittenAndReadBack (marked : Bool) (startsName : List Bool) (disabledJava : Bool)
    (javaIsDue : Prop) : Prop :=
  marked = false ∧ (∀ starts ∈ startsName, starts = false) ∧ (disabledJava = true → javaIsDue)

end SerializationVerdicts.Spec
