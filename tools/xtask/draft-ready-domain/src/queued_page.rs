// SPDX-License-Identifier: Apache-2.0

mod queued_page_decision;

pub use queued_page_decision::QueuedPageDecision;

/// Decides whether a queued-runs page can be counted, needs another read, or is incomplete.
pub const fn decide_queued_page(total: u64, runs_empty: bool, retry_delay_ms: Option<u64>) -> QueuedPageDecision {
  if total > 100 {
    return QueuedPageDecision::Stop;
  }
  if total == 0 || !runs_empty {
    return QueuedPageDecision::Count;
  }
  match retry_delay_ms {
    | Some(delay_ms) => QueuedPageDecision::RetryAfter(delay_ms),
    | None => QueuedPageDecision::Stop,
  }
}
