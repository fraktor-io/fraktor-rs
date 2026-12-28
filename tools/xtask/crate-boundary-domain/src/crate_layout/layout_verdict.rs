// SPDX-License-Identifier: Apache-2.0
use super::ExpectedName;

/// Verdict on the path and the package name of one crate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LayoutVerdict<'a> {
  Accepted,
  /// The path is not `crates/<group>/<role>`.
  WrongDepth,
  /// The role is not in the closed list, or the group or the name of an adaptor ends in a role. The
  /// crate is not frozen.
  WrongRole,
  WrongName(ExpectedName<'a>),
}
