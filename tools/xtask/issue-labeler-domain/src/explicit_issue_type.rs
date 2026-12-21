// SPDX-License-Identifier: Apache-2.0

/// Explicit GitHub issue kind selected from issue type metadata or unambiguous title/body cues.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExplicitIssueType {
  /// Explicit bug classification (`bug`).
  Bug,
  /// Explicit enhancement classification (`enhancement`).
  Enhancement,
}

impl ExplicitIssueType {
  /// Returns the canonical GitHub label name for this explicit issue type.
  #[must_use]
  pub const fn as_label(self) -> &'static str {
    match self {
      | Self::Bug => "bug",
      | Self::Enhancement => "enhancement",
    }
  }
}
