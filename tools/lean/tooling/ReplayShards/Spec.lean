-- SPDX-License-Identifier: Apache-2.0
import ReplayShards.Funs

/-! What the shards of `xtask replay-pool` promise (#3430). The split has no state that changes, so no
`.qnt` models it. The statements come from the matrices of the `quint` and `itf-mbt` jobs in
`.github/workflows/ci.yml` and from `tools/xtask/README.md`: exactly one shard of a job runs a suite
that has an owner, and the checks look for its replays on that shard. That each suite of `itf-mbt` has
an owner in the matrix is `MatrixPlan.Proofs.assign_covers_every_item`. -/

namespace ReplayShards.Spec
open Aeneas Aeneas.Std Result check_domain.replay_shards

/-- The job of the shard has a shard with this number. -/
def InMatrix (shard : Shard) (number : Usize) : Prop := 1 ≤ number.val ∧ number.val ≤ shard.shards.val

/-- The shard runs the suite, or a part of its tests. -/
def Runs (shard : Shard) (shards : Shards) : Prop := shard.runs shards = ok true

/-- The shard with this number in the job of `shard`. -/
def sibling (shard : Shard) (number : Usize) : Shard := { shard with number := number }

end ReplayShards.Spec
