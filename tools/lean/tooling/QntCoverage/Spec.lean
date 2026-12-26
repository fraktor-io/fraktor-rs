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

/-! ### `--pekko-specs`: which `*Spec` and which test cases a citation covers -/

/-- A line of the range `first`-`last`, both ends included. -/
def InRange (first last line : Nat) : Prop := first ≤ line ∧ line ≤ last

/-- What a cited path has in common with one path of the ledger. -/
structure Known where
  whole : Bool
  shared : Nat
  beside : Bool

/-- A complete path names this path of the ledger. -/
def Whole (known : List Known) (i : Nat) : Prop := ∃ k, known[i]? = some k ∧ k.whole = true

/-- No path of the ledger shares more of the short path, and this one shares its name at least. -/
def Closest (known : List Known) (i : Nat) : Prop :=
  ∃ k, known[i]? = some k ∧ 0 < k.shared ∧ ∀ (j : Nat) (other : Known), known[j]? = some other → other.shared ≤ k.shared

/-- One of the closest paths that a complete path in the same spec names. -/
def ClosestBeside (known : List Known) (i : Nat) : Prop :=
  Closest known i ∧ ∃ k, known[i]? = some k ∧ k.beside = true

def Only (p : Nat → Prop) (i : Nat) : Prop := p i ∧ ∀ j, p j → j = i

/-- What a short path means: the closest path, and among equals the one that is cited beside it. -/
def Means (known : List Known) (i : Nat) : Prop :=
  Only (Closest known) i ∨ Only (ClosestBeside known) i

/-- The open braces behind line `k` of a block, counted without those around the block. Line 0 opens
the block; `closes` are the braces that a line begins with, `change` is the rest of the line. -/
def height (closes : Nat → Nat) (change : Nat → Int) : Nat → Int
  | 0 => change 0
  | k + 1 => height closes change k - closes (k + 1) + change (k + 1)

/-- Line `k` closes the block: with the braces it begins with, or at its end. -/
def Closes (closes : Nat → Nat) (change : Nat → Int) : Nat → Prop
  | 0 => height closes change 0 ≤ 0
  | k + 1 => height closes change k - closes (k + 1) ≤ 0 ∨ height closes change (k + 1) ≤ 0

end QntCoverage.Spec
