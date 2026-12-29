// SPDX-License-Identifier: Apache-2.0

//! Source selection for the origin of a merged object.

/// Which objects supply the origin of a `with_fallback` merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OriginDecision {
  /// Keep the winner's origin.
  Winner,
  /// Keep the fallback's origin.
  Fallback,
  /// Combine both origins, winner first.
  Both,
}

impl OriginDecision {
  /// Selects the nonempty objects, keeping the winner's origin if both objects are empty.
  pub fn decide(winner_empty: bool, fallback_empty: bool) -> Self {
    match (winner_empty, fallback_empty) {
      | (_, true) => Self::Winner,
      | (true, false) => Self::Fallback,
      | (false, false) => Self::Both,
    }
  }
}
