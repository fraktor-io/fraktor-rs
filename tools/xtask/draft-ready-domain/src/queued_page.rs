// SPDX-License-Identifier: Apache-2.0

mod queued_page_decision;

pub use queued_page_decision::QueuedPageDecision;

/// Queued runs that one full page lists.
pub const QUEUED_RUNS_PER_PAGE: u64 = 100;

/// Queued runs of one workflow that five full pages can list. A longer queue is not counted.
pub const MAX_COUNTED_QUEUED_RUNS: u64 = 500;

/// Decides what to do with one page of the queued runs of a workflow.
///
/// `pages_before` full pages were counted before this one, `total` is the length of the whole list
/// as this page reports it, and `listed` is the number of runs on this page. `retry_delay_ms` is
/// `None` once no retry is left.
pub const fn decide_queued_page(
  pages_before: u32,
  total: u64,
  listed: u64,
  retry_delay_ms: Option<u64>,
) -> QueuedPageDecision {
  if total > MAX_COUNTED_QUEUED_RUNS {
    return QueuedPageDecision::Backpressure;
  }
  let listed_before = pages_before as u64 * QUEUED_RUNS_PER_PAGE;
  if total <= listed_before {
    return QueuedPageDecision::Count;
  }
  if listed == 0 {
    return match retry_delay_ms {
      | Some(delay_ms) => QueuedPageDecision::RetryAfter(delay_ms),
      | None => QueuedPageDecision::Backpressure,
    };
  }
  if listed >= QUEUED_RUNS_PER_PAGE && total - listed_before > QUEUED_RUNS_PER_PAGE {
    return QueuedPageDecision::ReadNext;
  }
  QueuedPageDecision::Count
}

/// Counts the queued waiting runs of one workflow at the final page of its read.
///
/// On a single page (`pages_before == 0`), every listed run came from one response, so all `seen`
/// runs offset `total`. Once pagination spans more than one page (`pages_before > 0`), non-waiting
/// runs listed on earlier pages may have left the queue and shifted waiting runs onto earlier
/// pages, so only counted `waiting` runs can offset `total`. Returns `None` on `u32` overflow.
pub const fn finish_workflow_queued_runs(pages_before: u32, total: u64, seen: u64, waiting: u32) -> Option<u32> {
  let accounted = if pages_before == 0 { seen } else { waiting as u64 };
  let unseen = if total > accounted { total - accounted } else { 0 };
  if unseen > u32::MAX as u64 {
    return None;
  }
  let sum = waiting as u64 + unseen;
  if sum > u32::MAX as u64 {
    None
  } else {
    Some(sum as u32)
  }
}
