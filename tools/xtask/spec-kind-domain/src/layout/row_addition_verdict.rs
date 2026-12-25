// SPDX-License-Identifier: Apache-2.0
/// Verdict on whether a lockfile row addition relative to base is permitted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowAdditionVerdict {
  /// Row is not newly added, base has no lockfile, or epoch-upgrade seeding permits it.
  Allowed,
  /// New row was added to `docs/verification/spec-layout.lock` without valid epoch-upgrade seeding.
  RowAdded,
}
