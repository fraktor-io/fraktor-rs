-- SPDX-License-Identifier: Apache-2.0
import ConfigEnv.Types

/-! The rules of Lightbend `config` v1.4.9 for the names of `CONFIG_FORCE_` variables, on lists
(`README.md:676-685`, #1017). -/

open Aeneas Aeneas.Std

namespace fraktor_config_domain.EnvSpec

/-- The byte `_`. -/
def underscore : Std.U8 := 95#u8

/-- The bytes of `CONFIG_FORCE_` (`README.md:677`). -/
def forcePrefix : List Std.U8 :=
  [67#u8, 79#u8, 78#u8, 70#u8, 73#u8, 71#u8, 95#u8, 70#u8, 79#u8, 82#u8, 67#u8, 69#u8, 95#u8]

/-- The bytes are the text of the README. -/
theorem forcePrefix_text : forcePrefix.map (·.val) = "CONFIG_FORCE_".toList.map Char.toNat := by
  decide

/-- The number of underscores that `bytes` starts with. -/
def leadingRun : List Std.U8 → Nat
  | [] => 0
  | byte :: rest => if byte = underscore then leadingRun rest + 1 else 0

/-- What a run of underscores becomes: `.`, `-`, or `_` (`README.md:680-682`). The README gives a
    longer run no meaning. -/
def separator : Nat → Option Std.U8
  | 1 => some 46#u8
  | 2 => some 45#u8
  | 3 => some 95#u8
  | _ => none

/-- The key that the bytes after the prefix spell, or `none` when a run of underscores has no
    meaning. -/
def key : List Std.U8 → Option (List Std.U8)
  | [] => some []
  | byte :: rest =>
    if byte = underscore then
      (separator (leadingRun rest + 1)).bind fun mark =>
        (key (rest.drop (leadingRun rest))).map (mark :: ·)
    else (key rest).map (byte :: ·)
termination_by bytes => bytes.length
decreasing_by all_goals simp

/-! The reference outcomes of `runEnvironment` in
`crates/config/kernel/specs/interface/config_resolution_contract.qnt` (#1018).
A key is one segment. A literal dot cannot be represented by splitting a variable name. -/

open env.env_lookup

/-- The only two ways a reference can name an environment value. -/
def namesValue (depth : Nat) (dot list : Bool) (answer : EnvLookup) : Prop :=
  (answer = .Name ↔ 0 < depth ∧ dot = false ∧ list = false) ∧
  (answer = .List ↔ depth = 1 ∧ dot = false ∧ list = true) ∧
  (answer = .Blocked ↔ depth = 0 ∨ dot = true ∨ (list = true ∧ 1 < depth))

/-- A cycle cannot supply an environment value. Only the enclosing field of a final lookup
    owns a cut. A first look back instead reads the layers below its active definition. -/
def chainOutcome (request : EnvLookup) (back : Option Bool) (parent : Option Std.Usize)
    (answer : EnvLookup) : Prop :=
  (back = some true → answer = .Blocked) ∧
  (∀ place, back = none → parent = some place → answer = .Cut place) ∧
  (back = some false ∨ (back = none ∧ parent = none) → answer = request)

/-- The first twelve fields use four bits. Each doubling of capacity adds a bit.
    Width is measured modulo the size of a 32-bit hash. -/
def fieldSlots (fields : Nat) : Nat := 2 ^ (4 + Nat.size ((fields - 1) / 12))

/-- The bit of a field's rank selected by the object mask has the parity of two hash bits. -/
def rankBit (hash mask index : Nat) : Bool :=
  mask.testBit index && (hash.testBit index ^^ hash.testBit (index + 16))

/-! ### Nested fields without a value (#3527)

The reference outcomes of `standsApart`, `isSettledAsHidden` and `exposesVariable` in the same contract. -/

/-- What the resolver goes into on the way to a reference. -/
inductive Step where
  /-- An operand of a merge stack. -/
  | layer
  /-- A list or an object that is written there. -/
  | container
  /-- What a reference that stands there refers to. -/
  | reference
deriving DecidableEq

/-- The way, its latest step first, went through a reference that is an operand of a merge layer. -/
def LedByLayer (way : List Step) : Prop := [.reference, .layer] <:+: way

/-- What stands at the end of the way is an operand of a merge layer, or such an operand leads to it. -/
def StandsApart (way : List Step) : Prop := LedByLayer way ∨ way.head? = some .layer

/-- Whether a reader is told that the field is gone. Readers that do not stand apart hear what the first of them heard,
    and every other reader sees the object as it is now. -/
def Told (apart : Prop) (gone : Bool) (first : Option Bool) : Prop :=
  (apart → gone = true) ∧ (¬ apart → first.getD gone = true)

/-- `HOCON.md:625-628,1536-1539` and the Config 1.4.9 observations in
    `config_resolution_contract.qnt` (`isResolvedAround`, `standsApart`, `exposesVariable`).
    A resolved parent settles the absence of a dropped field for everyone. Otherwise the readers must
    share a binding or both be private in the same context (exposure count and open field depth). -/
def StableAbsence (gone finder reader : Bool) (privates : Nat) (before after : Nat × Nat) : Prop :=
  gone = true ∨ ((reader = true ↔ finder = true ∧ privates = 0) ∧ (reader = false → before = after))

end fraktor_config_domain.EnvSpec
