// SPDX-License-Identifier: Apache-2.0
use super::{super::comparison::Verdict, Action, Generation, Metric, Notice, NoticeId, OpenNotice, RunCount, Track};

/// Everything the watch remembers between two events.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WatchState {
  /// The merge queue metric.
  pub mq: Track,
  /// The pull request metric.
  pub pr: Track,
  /// The notice about both metrics.
  pub notice: Notice,
  /// The baseline both metrics are compared with.
  pub baseline: Generation,
}

impl WatchState {
  /// A watch that has judged nothing yet.
  pub const NEW: Self =
    Self { mq: Track::NEW, pr: Track::NEW, notice: Notice::None { last: NoticeId(0) }, baseline: Generation(0) };

  pub(super) const fn look(self, metric: Metric, total: RunCount, verdict: Verdict) -> (Self, Action) {
    match metric {
      | Metric::MergeQueue => {
        let mq = self.mq.observe(total, verdict);
        let (notice, action) = self.notice.after(metric, self.mq.confirms(mq));
        (Self { mq, pr: self.pr, notice, baseline: self.baseline }, action)
      },
      | Metric::PullRequest => {
        let pr = self.pr.observe(total, verdict);
        let (notice, action) = self.notice.after(metric, self.pr.confirms(pr));
        (Self { mq: self.mq, pr, notice, baseline: self.baseline }, action)
      },
    }
  }

  pub(super) const fn acknowledge(self, sent: OpenNotice) -> Self {
    Self { mq: self.mq, pr: self.pr, notice: self.notice.acknowledge(sent), baseline: self.baseline }
  }

  /// Closes the notice and starts both metrics over. The baseline stays: replacing it here would
  /// hide a slowdown that is still there.
  pub(super) const fn close(self, id: NoticeId) -> Self {
    if !self.notice.is_open(id) {
      return self;
    }
    Self { mq: self.mq.clear(), pr: self.pr.clear(), notice: Notice::None { last: id }, baseline: self.baseline }
  }

  /// Moves to the next baseline and starts both metrics over. An open notice stays open.
  pub(super) const fn rebaseline(self) -> Self {
    Self { mq: self.mq.clear(), pr: self.pr.clear(), notice: self.notice, baseline: self.baseline.next() }
  }
}
