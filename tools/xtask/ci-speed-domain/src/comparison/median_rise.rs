// SPDX-License-Identifier: Apache-2.0
/// Whether the median rose enough to matter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MedianRise {
  /// The latest median is less than 10% above the baseline median.
  BelowLimit,
  /// The latest median is at least 10% above the baseline median.
  AtLeastLimit,
}

impl MedianRise {
  pub(super) const fn reaches_limit(self) -> bool {
    match self {
      | Self::AtLeastLimit => true,
      | Self::BelowLimit => false,
    }
  }
}
