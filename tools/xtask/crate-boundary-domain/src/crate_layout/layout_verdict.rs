// SPDX-License-Identifier: Apache-2.0
use super::ExpectedName;

/// Verdict on the path and the package name of one crate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LayoutVerdict<'a> {
  Accepted,
  /// The path is not `crates/<group>/<role>`.
  WrongDepth,
  /// The group ends in `-domain`, or the role is a domain role other than `kernel-domain` and
  /// `typed-domain`. The crate is not frozen.
  WrongDomainRole,
  WrongName(ExpectedName<'a>),
}
