-- SPDX-License-Identifier: Apache-2.0
import ReplayShards.Funs

/-! What the shards of `xtask replay-pool` promise (#3430). The split has no state that changes, so no
`.qnt` models it. The statements come from the matrix of the `itf-mbt` job in
`.github/workflows/ci.yml` and from `tools/xtask/README.md`: exactly one shard of the matrix runs a
suite, and the checks look for its replays on that shard. -/

namespace ReplayShards.Spec
open Aeneas Aeneas.Std Result check_domain.replay_shards

/-- What the table of `xtask replay-pool` says about the shards of a suite. -/
structure Suite where
  shards : Shards
  group : Group

/-- The matrix of the `itf-mbt` job has a shard with this number. -/
def InMatrix (number : Usize) : Prop := 1 ≤ number.val ∧ number.val ≤ CACHED_SHARDS.val

/-- The shard runs the suite, or a part of its tests. -/
def Runs (shard : Shard) (suite : Suite) : Prop := shard.runs suite.shards suite.group = ok true

/-- `Runs` for a shard of the `itf-mbt` job, to filter a table with it. -/
def cachedRuns (number : Usize) (suite : Suite) : Bool :=
  match (Shard.runs (.Cached number) suite.shards suite.group).match with
  | .ok true => true
  | _ => false

/-- The shard with this number in the job of `shard`. -/
def sibling (shard : Shard) (number : Usize) : Shard :=
  match shard with
  | .Live _ => .Live number
  | .Cached _ => .Cached number

end ReplayShards.Spec
