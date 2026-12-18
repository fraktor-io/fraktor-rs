// SPDX-License-Identifier: Apache-2.0

/// The protected head of the merge queue as the shell read it.
///
/// The shell maps an unknown state or a negative elapsed time to `Unreadable`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueHead {
  Empty,
  Building { elapsed_secs: u64 },
  Landing,
  Unreadable,
}

/// Why a batch waits for the queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeferReason {
  HeadInProgress,
  HeadLanding,
  QueueUnreadable,
}

/// Result of the queue guard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueVerdict {
  Clear,
  Defer(DeferReason),
}

/// Protects a queue head that has built for at least `threshold_secs` or is landing.
///
/// `force` accepts the cost of resetting the queue. It never accepts missing evidence, so an
/// unreadable queue always defers.
#[must_use]
pub fn guard(head: QueueHead, threshold_secs: u64, force: bool) -> QueueVerdict {
  match head {
    | QueueHead::Empty => QueueVerdict::Clear,
    | QueueHead::Building { elapsed_secs } => {
      if force || elapsed_secs < threshold_secs {
        QueueVerdict::Clear
      } else {
        QueueVerdict::Defer(DeferReason::HeadInProgress)
      }
    },
    | QueueHead::Landing => {
      if force {
        QueueVerdict::Clear
      } else {
        QueueVerdict::Defer(DeferReason::HeadLanding)
      }
    },
    | QueueHead::Unreadable => QueueVerdict::Defer(DeferReason::QueueUnreadable),
  }
}
