-- SPDX-License-Identifier: Apache-2.0
namespace ExceptionTypeName

/-- The ASCII codes of `text`. -/
def ascii (text : String) : List Nat :=
  text.toList.map Char.toNat

/-- A name breaks the rule when some stem, possibly empty, is followed by `Exception`. -/
def Forbidden (name : List Nat) : Prop :=
  ∃ stem, name = stem ++ ascii "Exception"

/-- The name that the rule suggests for a stem. -/
def suggested (stem : List Nat) : List Nat :=
  stem ++ ascii "Error"

end ExceptionTypeName
