// SPDX-License-Identifier: Apache-2.0
use super::super::comparison::Verdict;

/// How often in a row a metric was judged `Slower`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Streak {
  /// The last counted verdict was not `Slower`.
  Clear,
  /// The last counted verdict was the first `Slower`.
  SeenOnce,
  /// `Slower` was counted twice in a row. Only a person ends this state.
  Confirmed,
}

impl Streak {
  pub(super) const fn is_confirmed(self) -> bool {
    match self {
      | Self::Confirmed => true,
      | Self::Clear | Self::SeenOnce => false,
    }
  }

  /// The streak after a counted verdict.
  pub(super) const fn after(self, verdict: Verdict) -> Self {
    match (self, verdict) {
      | (Self::Confirmed, _) | (Self::SeenOnce, Verdict::Slower) => Self::Confirmed,
      | (Self::Clear, Verdict::Slower) => Self::SeenOnce,
      | (_, Verdict::Inconclusive | Verdict::WithinMargin) => Self::Clear,
      | (_, Verdict::Unreadable | Verdict::Insufficient) => self,
    }
  }
}
