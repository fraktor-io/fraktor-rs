-- SPDX-License-Identifier: Apache-2.0
import MergeGroupSplit.Funs

/-! What the split of `merge-group-tests` and `check-tests-workspace` promises, from
`tools/xtask/specs/merge_group_split.qnt` (#2177), and what the join of the inventories of both
shards promises, from `tools/xtask/specs/boundary/shard_inventory_boundary.qnt`. -/

namespace MergeGroupSplit.Spec
open Aeneas Aeneas.Std Result check_domain.merge_group_split

/-- A test executable of today's build: its package, and the name and the kind of its target. -/
structure Suite where
  owner : String
  target : String
  kind : SuiteKind

/-- The two facts `place` reads about a name: whether shard 2 has to take it, and its hash. -/
structure Names where
  pinned : String → Bool
  low : String → Bool

def placement (names : Names) (suite : Suite) : Result Placement :=
  place suite.kind (names.pinned suite.target) (names.low suite.target)

/-- `suite` runs in `shard`. -/
def runsIn (names : Names) (shard : Shard) (suite : Suite) : Bool :=
  match (placement names suite).match, shard with
  | .ok (.Run .First), .First => true
  | .ok (.Run .Second), .Second => true
  | _, _ => false

/-- A shard can select the suite. -/
def supported (suite : Suite) : Bool :=
  match suite.kind with
  | .Other => false
  | _ => true

/-- There was something to compare and the comparison found no difference. -/
def whole (facts : SplitFacts) : Prop :=
  0 < facts.suites.val ∧ facts.missing.val = 0 ∧ facts.extra.val = 0 ∧ facts.built_twice.val = 0 ∧
    facts.unsupported.val = 0

/-- The inventory of `shard` lists exactly the suites that run in it: `Inventory(halfOf(shard))` at
`shard_inventory_boundary.qnt:42`. -/
def wholeHalf (names : Names) (suites : List Suite) (shard : Shard) (listed : List Suite) : Prop :=
  ∀ suite, suite ∈ listed ↔ suite ∈ suites ∧ runsIn names shard suite = true

/-- Both inventories arrived and neither differs from its half: `bothWhole` at
`shard_inventory_boundary.qnt:49`. -/
def joinable (facts : InventoryFacts) : Prop :=
  facts.absent.val = 0 ∧ facts.unplanned.val = 0 ∧ facts.missing.val = 0

end MergeGroupSplit.Spec
