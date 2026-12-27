// SPDX-License-Identifier: Apache-2.0
/// The registered crates of the cluster family (`docs/design/cluster-port-plan.md` section 2).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterCrate {
  Coordination,
  CoordinationDomain,
  ClusterDomain,
  ClusterKernel,
  ClusterBundle,
  ClusterTools,
  ClusterTyped,
  DdataDomain,
  DdataPort,
  DdataKernel,
  DdataAdaptorLmdb,
  DdataBundle,
  ShardingDomain,
  ShardingKernel,
  ShardingBundle,
  ShardingTyped,
}
