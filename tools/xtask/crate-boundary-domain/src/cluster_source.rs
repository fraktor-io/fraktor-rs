// SPDX-License-Identifier: Apache-2.0
use crate::ClusterCrate;

/// The side of the cluster family that a package with dependencies is on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterSource {
  Registered(ClusterCrate),
  /// A crate with a name of the family that nobody registered.
  Unregistered,
  /// A persistence crate, which sharding will use and which never uses the cluster.
  Persistence,
  /// Every other package.
  Outside,
}
