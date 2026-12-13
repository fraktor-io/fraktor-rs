import HeavyQueueGuard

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

end SerializationVerdicts.Spec
