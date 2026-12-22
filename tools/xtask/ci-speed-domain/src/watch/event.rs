// SPDX-License-Identifier: Apache-2.0
use super::{super::comparison::Verdict, Metric, NoticeId, OpenNotice, RunCount};

/// One input of the watch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
  /// One metric was judged.
  Looked {
    /// The judged metric.
    metric: Metric,
    /// Runs of the metric counted so far, not only the new ones.
    total: RunCount,
    /// The answer.
    verdict: Verdict,
  },
  /// A notice was delivered with this number and these metrics.
  Acked(OpenNotice),
  /// A person closed the notice.
  Closed(NoticeId),
  /// A person replaced the baseline.
  Rebaselined,
}
