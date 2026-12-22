// SPDX-License-Identifier: Apache-2.0
use super::Metric;

/// The metrics an open notice reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reported {
  /// Only the merge queue.
  MergeQueue,
  /// Only pull requests.
  PullRequest,
  /// Both metrics.
  Both,
}

impl Reported {
  pub(super) const fn only(metric: Metric) -> Self {
    match metric {
      | Metric::MergeQueue => Self::MergeQueue,
      | Metric::PullRequest => Self::PullRequest,
    }
  }

  pub(super) const fn is_same(self, other: Self) -> bool {
    match (self, other) {
      | (Self::MergeQueue, Self::MergeQueue) | (Self::PullRequest, Self::PullRequest) | (Self::Both, Self::Both) => {
        true
      },
      | (Self::MergeQueue, _) | (Self::PullRequest, _) | (Self::Both, _) => false,
    }
  }

  /// Adds a metric, or `None` when the notice already reports it.
  pub(super) const fn with(self, metric: Metric) -> Option<Self> {
    match (self, metric) {
      | (Self::MergeQueue, Metric::PullRequest) | (Self::PullRequest, Metric::MergeQueue) => Some(Self::Both),
      | (Self::Both, _) | (Self::MergeQueue, Metric::MergeQueue) | (Self::PullRequest, Metric::PullRequest) => None,
    }
  }
}
