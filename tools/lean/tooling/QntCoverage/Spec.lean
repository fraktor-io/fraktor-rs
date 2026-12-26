-- SPDX-License-Identifier: Apache-2.0
/-!
The rules of `xtask qnt-coverage` as `tools/xtask/README.md` states them, without the packed words
of the implementation. A name is a list of byte values.
-/
namespace QntCoverage.Spec

def upper (c : Nat) : Bool := decide (65 ≤ c ∧ c ≤ 90)

def lowerOrDigit (c : Nat) : Bool := decide ((97 ≤ c ∧ c ≤ 122) ∨ (48 ≤ c ∧ c ≤ 57))

def alphanumeric (c : Nat) : Bool := upper c || lowerOrDigit c

/-- Two neighbours are in one word unless one of them is a separator or a camel-case hump lies
between them. -/
def sameWord (a b : Nat) : Bool :=
  alphanumeric a && alphanumeric b && !(lowerOrDigit a && upper b)

def lower (c : Nat) : Nat := if upper c then c + 32 else c

def bytes (text : String) : List Nat := text.toList.map Char.toNat

def markers : List (List Nat) := [bytes "bug", bytes "mutant", bytes "broken"]

/-- A name marks a mutant when one of its whole words, in any letter case, is a marker. -/
def namesMutant (name : List Nat) : Prop :=
  ∃ word ∈ name.splitBy sameWord, word.map lower ∈ markers

instance (name : List Nat) : Decidable (namesMutant name) := by
  unfold namesMutant; infer_instance

end QntCoverage.Spec
