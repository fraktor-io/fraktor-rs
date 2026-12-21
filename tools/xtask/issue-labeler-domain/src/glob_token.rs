// SPDX-License-Identifier: Apache-2.0

/// Single token parsed from a `.github/labeler.yml` glob pattern.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GlobToken {
  /// Literal byte match.
  Literal(u8),
  /// Single-segment wildcard `*` matching any bytes except `/`.
  Star,
  /// Multi-segment wildcard `**` matching any bytes including `/`.
  DoubleStar,
  /// Directory-prefix wildcard `**/` matching zero or more directories (`""` or `<anything>/`).
  DoubleStarSlash,
}
