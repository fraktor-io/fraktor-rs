-- SPDX-License-Identifier: Apache-2.0
import MatrixPlan.Types

/-!
The plan of a test matrix, as `tools/xtask/specs/boundary/matrix_plan_boundary.qnt` says it, and the
weight of a part, as `tools/xtask/specs/boundary/part_weight_boundary.qnt` says it. The weights are
natural numbers here, with the cap that a sum has in 64 bits.

| Definition | Quint |
|---|---|
| `num` | `SIZES` |
| `EndsWithin` | `contractHolds` of `part_weight_boundary.qnt` |
| `neededOf` | `neededOf` |
| `Automatic` | `automaticOf`, `automaticIsLeast`, `automaticLeavesRunners` |
| `loadOf` | `loadOf` |
| `Heaviest` | `isNext` |
| `Lightest` | `isLightest` |
| `Lpt` | `assignPart`, `everyItemHasOneShard` |
-/
namespace MatrixPlan.Spec

open Aeneas Aeneas.Std check_domain.matrix_plan

/-- The number of shards of a size. -/
def num : MatrixSize → Nat
  | .One => 1
  | .Two => 2
  | .Four => 4
  | .Eight => 8
  | .Sixteen => 16

/-- A sum in 64 bits, capped. -/
def capAdd (a b : Nat) : Nat := min (a + b) (2 ^ 64 - 1)

/-- `n / d` rounded up; a divisor of 0 counts as 1. -/
def ceilDiv (n d : Nat) : Nat := if n = 0 then 0 else if d = 0 then n else (n - 1) / d + 1

/-- A part with so many tests can end within `s` seconds. After its builds the pool of its tests has
the time for the longest of them, and for the work of all of them, in hundredths of a second. -/
def EndsWithin (cost : Cost) (tests : U64) (s : Nat) : Prop :=
  cost.base.val + cost.longest.val ≤ s ∧
    cost.base.val * 100 + tests.val * cost.test.val ≤ s * 100

def totalOf (items : List Item) : Nat := items.foldl (fun sum x => capAdd sum x.weight.val) 0

def heaviestOf (items : List Item) : Nat := items.foldl (fun m x => max m x.weight.val) 0

/-- The weight that a shard has. -/
def loadOf (items : List Item) (shard : Nat) : Nat :=
  items.foldl (fun sum x => if x.shard.val = shard then capAdd sum x.weight.val else sum) 0

/-- The shards that the work can use: no shard ends before the heaviest item. -/
def neededOf (items : List Item) (budget : Nat) : Nat :=
  ceilDiv (totalOf items) (max (heaviestOf items) budget)

/-- The size without a variable: the smallest that has the needed shards, or 8. The 38 runners
divided by the 4 Ready pull requests are 9, and 8 is the largest size below. -/
def Automatic (items : List Item) (budget : Nat) (size : MatrixSize) : Prop :=
  num size ≤ 8 ∧ (neededOf items budget ≤ num size ∨ num size = 8) ∧
    ∀ other, neededOf items budget ≤ num other → num size ≤ num other

/-- Item `i` has no shard, and no item without a shard is heavier. -/
def Heaviest (items : List Item) (i : Nat) : Prop :=
  ∃ x, items[i]? = some x ∧ x.shard.val = 0 ∧
    ∀ (j : Nat) (y : Item), items[j]? = some y → y.shard.val = 0 → y.weight.val ≤ x.weight.val

/-- `shard` is one of `1..count`, no other has a smaller load, and each before it has a larger. -/
def Lightest (items : List Item) (count shard : Nat) : Prop :=
  1 ≤ shard ∧ shard ≤ count ∧ (∀ s, 1 ≤ s → s ≤ count → loadOf items shard ≤ loadOf items s) ∧
    ∀ s, 1 ≤ s → s < shard → loadOf items shard < loadOf items s

/-- Longest processing time first: while an item has no shard, the heaviest of them goes to the
lightest shard. -/
inductive Lpt (count : Nat) : List Item → List Item → Prop
  | done (items) (all : ∀ x ∈ items, x.shard.val ≠ 0) : Lpt count items items
  | step (items result) (i : Nat) (x : Item) (shard : U32) (at_i : items[i]? = some x)
      (heaviest : Heaviest items i) (lightest : Lightest items count shard.val)
      (rest : Lpt count (items.set i { x with shard := shard }) result) : Lpt count items result

/-- The items before the first step. -/
def cleared (items : List Item) : List Item := items.map fun x => { x with shard := 0#u32 }

end MatrixPlan.Spec
