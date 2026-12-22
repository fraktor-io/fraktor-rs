// SPDX-License-Identifier: Apache-2.0
use super::{Action, Metric, NoticeId, OpenNotice, Reported};

/// The only notice the watch can have open.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Notice {
  /// No notice is open.
  None {
    /// The number of the last notice, or 0 before the first one.
    last: NoticeId,
  },
  /// The notice is open and its delivery is not acknowledged.
  Pending(OpenNotice),
  /// The notice is open and was delivered.
  Sent(OpenNotice),
}

impl Notice {
  /// The notice after a look at `metric`, and what to send.
  pub(super) const fn after(self, metric: Metric, confirmed: bool) -> (Self, Action) {
    if confirmed {
      self.report(metric)
    } else {
      (self, self.reminder())
    }
  }

  /// Reports a metric that was just confirmed.
  const fn report(self, metric: Metric) -> (Self, Action) {
    match self {
      | Self::None { last } => {
        (Self::Pending(OpenNotice { id: last.next(), metrics: Reported::only(metric) }), Action::Open)
      },
      | Self::Pending(current) | Self::Sent(current) => match current.metrics.with(metric) {
        | Some(metrics) => (Self::Pending(OpenNotice { id: current.id, metrics }), Action::Append),
        | None => (self, self.reminder()),
      },
    }
  }

  /// What to send when the notice did not change.
  const fn reminder(self) -> Action {
    match self {
      | Self::Pending(_) => Action::Resend,
      | Self::None { .. } | Self::Sent(_) => Action::Nothing,
    }
  }

  /// Marks the notice delivered when `sent` is what it says now. A delivery from before a metric was
  /// added changes nothing, so the added metric is still sent.
  pub(super) const fn acknowledge(self, sent: OpenNotice) -> Self {
    match self {
      | Self::Pending(current) if current.is_same(sent) => Self::Sent(current),
      | Self::None { .. } | Self::Pending(_) | Self::Sent(_) => self,
    }
  }

  /// Whether the notice with this number is open.
  pub(super) const fn is_open(self, id: NoticeId) -> bool {
    match self {
      | Self::None { .. } => false,
      | Self::Pending(current) | Self::Sent(current) => current.id.0 == id.0,
    }
  }
}
