// SPDX-License-Identifier: Apache-2.0
/// Runs on one side of a comparison, at most [`SampleCount::FULL`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SampleCount(u8);

impl SampleCount {
  /// Runs each side needs before the comparison says anything about speed.
  pub const FULL: u8 = 30;

  /// Accepts a count of at most [`Self::FULL`] runs.
  pub const fn new(runs: u8) -> Option<Self> {
    if runs > Self::FULL {
      None
    } else {
      Some(Self(runs))
    }
  }

  pub(super) const fn is_full(self) -> bool {
    self.0 == Self::FULL
  }
}
