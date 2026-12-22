// SPDX-License-Identifier: Apache-2.0
use super::{NoticeId, Reported};

/// A notice nobody closed yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OpenNotice {
  /// Its number.
  pub id: NoticeId,
  /// The metrics it reports.
  pub metrics: Reported,
}

impl OpenNotice {
  /// Whether `other` has the same number and reports the same metrics.
  pub(super) const fn is_same(self, other: Self) -> bool {
    self.id.0 == other.id.0 && self.metrics.is_same(other.metrics)
  }
}
