// SPDX-License-Identifier: Apache-2.0
use super::{super::comparison::Verdict, RunCount, Streak};

/// The progress of one metric towards a notice.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Track {
  /// How often in a row the metric was judged `Slower`.
  pub streak: Streak,
  /// The run total at the last counted verdict.
  pub counted_at: Option<RunCount>,
}

impl Track {
  /// A metric that was never judged.
  pub const NEW: Self = Self { streak: Streak::Clear, counted_at: None };

  /// Counts a verdict when it says something about speed and enough new runs arrived.
  pub(super) const fn observe(self, total: RunCount, verdict: Verdict) -> Self {
    match verdict {
      | Verdict::Unreadable | Verdict::Insufficient => return self,
      | Verdict::Inconclusive | Verdict::WithinMargin | Verdict::Slower => {},
    }
    if let Some(earlier) = self.counted_at {
      if !total.is_new_since(earlier) {
        return self;
      }
    }
    Self { streak: self.streak.after(verdict), counted_at: Some(total) }
  }

  /// Whether `after`, the next state of this metric, is its first confirmed one.
  pub(super) const fn confirms(self, after: Self) -> bool {
    !self.streak.is_confirmed() && after.streak.is_confirmed()
  }

  /// Ends the streak. `counted_at` stays, so the records counted before do not count again.
  pub(super) const fn clear(self) -> Self {
    Self { streak: Streak::Clear, counted_at: self.counted_at }
  }
}
