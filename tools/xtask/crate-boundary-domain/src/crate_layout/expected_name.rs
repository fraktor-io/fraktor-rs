// SPDX-License-Identifier: Apache-2.0
/// The one package name that a crate directory accepts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpectedName<'a> {
  /// The name that the table pins to the path.
  Pinned(&'a [u8]),
  /// `fraktor-<group>`, for `crates/<group>/bundle`.
  Bundle { group: &'a [u8] },
  /// `fraktor-<group>-<role>`, for every other `crates/<group>/<role>`.
  Role { group: &'a [u8], role: &'a [u8] },
}
