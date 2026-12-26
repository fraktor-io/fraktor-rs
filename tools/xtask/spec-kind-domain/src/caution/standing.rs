// SPDX-License-Identifier: Apache-2.0
/// What `docs/pekko-differences/` has for an issue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Standing {
  /// No entry.
  Absent,
  /// Entries that are all to be brought back to Pekko.
  Temporary,
  /// At least one entry that stays.
  Lasting,
}
