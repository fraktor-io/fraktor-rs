// SPDX-License-Identifier: Apache-2.0
use crate::ClusterCrate;

/// What the name of a workspace package says about the cluster family.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ClusterName {
  /// The registered crate with exactly this name.
  pub registered: Option<ClusterCrate>,
  /// The name starts like the names of the family.
  pub in_family: bool,
  /// The name starts like the names of the persistence crates.
  pub in_persistence: bool,
}
