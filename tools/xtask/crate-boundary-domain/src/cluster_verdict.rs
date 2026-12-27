// SPDX-License-Identifier: Apache-2.0
/// The decision on one dependency edge from or into the cluster family.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ClusterVerdict {
  Allowed,
  /// The edge is not in the dependency direction of the family.
  WrongDirection,
  /// A kernel or a typed crate depends on a logging facade.
  FacadeInKernel,
  /// An adaptor depends on an external crate that nobody approved.
  UnapprovedExternal,
}
