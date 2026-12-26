-- SPDX-License-Identifier: Apache-2.0
namespace GenericException

/-- A file breaks the ratchet when it has sites without a row, or when its row does not state the
    number of its sites. A row that states zero is not allowed. -/
def Breaks (count : Nat) : Option Nat → Prop
  | none => 0 < count
  | some cap => count ≠ cap ∨ cap = 0

end GenericException
