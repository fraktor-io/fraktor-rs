// SPDX-License-Identifier: Apache-2.0
use crate::ClusterCrate;

/// What a declared dependency points at, seen from the cluster family.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterTarget {
  Cluster(ClusterCrate),
  ActorPort,
  ActorKernelDomain,
  ActorKernel,
  ActorBundle,
  ActorTyped,
  RemoteKernel,
  RemoteBundle,
  ConfigKernel,
  /// Any other crate of the repository.
  OtherLocal,
  /// A crate that writes log records, such as `tracing`.
  LoggingFacade,
  ParkingLot,
  /// Any other crate from outside the repository.
  OtherExternal,
}
