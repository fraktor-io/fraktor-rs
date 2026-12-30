-- SPDX-License-Identifier: Apache-2.0
import MergeGroupSplit.Funs

/-! What the split of `merge-group-tests` and `check-tests-workspace` promises, from
`tools/xtask/specs/merge_group_split.qnt` (#2177), and what the join of the inventories of both
shards of `check-tests-workspace` promises, from
`tools/xtask/specs/boundary/shard_inventory_boundary.qnt`. -/

namespace MergeGroupSplit.Spec
open Aeneas Aeneas.Std Result check_domain.merge_group_split

/-- The number of jobs: `counts` at `merge_group_split.qnt:50`. -/
def size : ShardCount → Nat
  | .Two => 2
  | .Four => 4
  | .Eight => 8
  | .Sixteen => 16

/-- `integrationShards` at `merge_group_split.qnt:54`. -/
def integrationShards : ShardCount → Nat
  | .Two => 0
  | .Four => 2
  | .Eight | .Sixteen => 4

/-- `namedShards` at `merge_group_split.qnt:55`. -/
def namedShards (count : ShardCount) : Nat := size count - integrationShards count

/-- `firstBuckets` at `merge_group_split.qnt:57`. -/
def firstBuckets : ShardCount → Nat
  | .Two => 192
  | .Four => 96
  | .Eight | .Sixteen => 16

/-- `shardOf` at `merge_group_split.qnt:85`, with `none` for its 0. -/
def shardOf (count : ShardCount) : Suite → Option Nat
  | .Lib => some 1
  | .Held => some 2
  | .Integration slot =>
    some (if integrationShards count = 0 then 2
      else namedShards count + 1 + slot.val % integrationShards count)
  | .Named bucket =>
    some (if bucket.val < firstBuckets count then 1
      else 2 + bucket.val % (namedShards count - 1))
  | .Other => none

/-- The number of the shard, if there is one. -/
def number? : Placement → Option Nat
  | .Run shard => some shard.number.val
  | .Unsupported => none

inductive Kind where
  | lib
  | test
  | other

/-- A test executable of today's build: its package, and the name and the kind of its target. -/
structure TestTarget where
  owner : String
  target : String
  kind : Kind

/-- What the split reads about names: whether a package that shard 1 leaves out has a target of the
name, the slot of a package, and the first byte of the hash of a name. -/
structure Names where
  held : String → Bool
  slot : String → Std.U8
  bucket : String → Std.U8

def suiteOf (names : Names) (suite : TestTarget) : Suite :=
  match suite.kind with
  | .lib => .Lib
  | .other => .Other
  | .test =>
    if suite.target = "integration" then .Integration (names.slot suite.owner)
    else if names.held suite.target then .Held
    else .Named (names.bucket suite.target)

/-- `suite` runs in shard `shard` of `count`. -/
def runsIn (names : Names) (count : ShardCount) (shard : Nat) (suite : TestTarget) : Bool :=
  match (place (suiteOf names suite) count).match with
  | .ok placement => number? placement == some shard
  | _ => false

/-- A shard can select the suite. -/
def supported (suite : TestTarget) : Bool :=
  match suite.kind with
  | .other => false
  | _ => true

/-- There was something to compare and the comparison found no difference. -/
def whole (facts : SplitFacts) : Prop :=
  0 < facts.suites.val ∧ facts.missing.val = 0 ∧ facts.extra.val = 0 ∧ facts.built_twice.val = 0 ∧
    facts.unsupported.val = 0

/-- The inventory of `shard` lists exactly the suites that run in it: `Inventory(halfOf(shard))` at
`shard_inventory_boundary.qnt:42`. -/
def wholeHalf (names : Names) (suites : List TestTarget) (shard : Nat) (listed : List TestTarget) :
    Prop :=
  ∀ suite, suite ∈ listed ↔ suite ∈ suites ∧ runsIn names .Two shard suite = true

/-- Both inventories arrived and neither differs from its half: `bothWhole` at
`shard_inventory_boundary.qnt:49`. -/
def joinable (facts : InventoryFacts) : Prop :=
  facts.absent.val = 0 ∧ facts.unplanned.val = 0 ∧ facts.missing.val = 0

end MergeGroupSplit.Spec
