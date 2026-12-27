// SPDX-License-Identifier: Apache-2.0
use super::ExpectedName;

/// Verdict on the path and the package name of one crate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LayoutVerdict<'a> {
  Accepted,
  /// The path is not `crates/<group>/<role>`.
  WrongDepth,
  /// The group or the role ends in `-domain`, and the crate is not frozen.
  WrongDomainRole,
  WrongName(ExpectedName<'a>),
}
