// SPDX-License-Identifier: Apache-2.0
/// Ordering and uniqueness verdict for one row parsed from `docs/verification/spec-layout.lock`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LockRowOrder {
  /// Row is unique and in lexicographic order.
  Ok,
  /// Row already appeared earlier in the lockfile.
  Duplicate,
  /// Row appears out of lexicographic order after the previous row.
  Unsorted,
}
