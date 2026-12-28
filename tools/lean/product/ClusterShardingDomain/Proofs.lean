/- Proofs about the decisions of `fraktor-cluster-sharding-kernel-domain` (#884).

The statements translate the three contracts under `crates/cluster-sharding/kernel-domain/specs/interface/`.
`LawfulEq` and the hypotheses about `compare_version`, `as_ref`, `cmp` and `clone` say only that the caller's
types answer; they exclude no value. `Spec.Fits` and the `hcap` hypotheses say that a collection has room for
the elements of the event, which no `Vec` can go beyond. -/
import ClusterShardingDomain.AllocationProofs
import ClusterShardingDomain.RelativeLimitProofs
import ClusterShardingDomain.DeprecatedProofs
import ClusterShardingDomain.CoordinatorProofs
import ClusterShardingDomain.EntityProofs
