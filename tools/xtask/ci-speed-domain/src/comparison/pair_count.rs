// SPDX-License-Identifier: Apache-2.0
use super::SampleCount;

/// Twice the pairs of one baseline and one latest run that satisfy an order, plus the tied pairs.
///
/// Doubling counts a tie as half a pair without a fraction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PairCount(u16);

impl PairCount {
  /// Pairs of two full sides. The doubled count lies around this value when neither side is slower.
  const PAIRS: u16 = SampleCount::FULL as u16 * SampleCount::FULL as u16;
  /// The doubled count when every pair satisfies the order.
  pub const MAX: u16 = 2 * Self::PAIRS;

  /// Accepts a doubled count of at most [`Self::MAX`].
  pub const fn new(doubled: u16) -> Option<Self> {
    if doubled > Self::MAX {
      None
    } else {
      Some(Self(doubled))
    }
  }

  /// Whether the Mann-Whitney test of two full sides puts the order at `z >= 2.33` (one-sided 1%).
  ///
  /// With `d = 2U - nm`, `z >= 2.33` is `3 d^2 >= 5.43 nm(n + m + 1)`. Both sides are multiplied by
  /// 100 to stay in integers.
  pub(super) const fn is_significant(self) -> bool {
    if self.0 <= Self::PAIRS {
      return false;
    }
    let excess = (self.0 - Self::PAIRS) as u64;
    300 * excess * excess >= 543 * Self::PAIRS as u64 * (2 * SampleCount::FULL as u64 + 1)
  }
}
