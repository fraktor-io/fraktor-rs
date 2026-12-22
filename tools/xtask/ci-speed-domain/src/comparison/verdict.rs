// SPDX-License-Identifier: Apache-2.0
/// The answer of one comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
  /// The records could not be read.
  Unreadable,
  /// One side has fewer than 30 runs.
  Insufficient,
  /// The runs support neither `Slower` nor `WithinMargin`.
  Inconclusive,
  /// The latest runs are less than 20% slower. A smaller slowdown is still possible.
  WithinMargin,
  /// The latest runs are slower than the baseline.
  Slower,
}
