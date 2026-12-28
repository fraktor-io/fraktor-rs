// SPDX-License-Identifier: Apache-2.0
use draft_ready_domain::queued_page::{
  decide_queued_page, finish_workflow_queued_runs, QueuedPageDecision, MAX_COUNTED_QUEUED_RUNS, QUEUED_RUNS_PER_PAGE,
};

#[test]
fn a_full_page_leads_to_the_next_one_only_while_runs_are_left() {
  assert_eq!(decide_queued_page(0, 100, 100, None), QueuedPageDecision::Count);
  assert_eq!(decide_queued_page(0, 101, 100, None), QueuedPageDecision::ReadNext);
  assert_eq!(decide_queued_page(1, 200, 100, None), QueuedPageDecision::Count);
  assert_eq!(decide_queued_page(1, 201, 100, None), QueuedPageDecision::ReadNext);
  assert_eq!(decide_queued_page(0, 300, 99, None), QueuedPageDecision::Count);
}

#[test]
fn the_longest_counted_queue_ends_on_its_last_page() {
  let pages = u32::try_from(MAX_COUNTED_QUEUED_RUNS / QUEUED_RUNS_PER_PAGE).unwrap();
  for before in 0..pages {
    let expected = if before + 1 < pages { QueuedPageDecision::ReadNext } else { QueuedPageDecision::Count };
    assert_eq!(decide_queued_page(before, MAX_COUNTED_QUEUED_RUNS, QUEUED_RUNS_PER_PAGE, None), expected);
  }
}

#[test]
fn a_queue_beyond_the_bound_is_backpressure_on_every_page() {
  for before in [0, 1, 4, u32::MAX] {
    for total in [MAX_COUNTED_QUEUED_RUNS + 1, u64::MAX] {
      for listed in [0, 100, u64::MAX] {
        assert_eq!(decide_queued_page(before, total, listed, Some(1_000)), QueuedPageDecision::Backpressure);
      }
    }
  }
}

#[test]
fn an_empty_page_is_read_again_until_no_retry_is_left() {
  assert_eq!(decide_queued_page(0, 19, 0, Some(1_000)), QueuedPageDecision::RetryAfter(1_000));
  assert_eq!(decide_queued_page(0, 19, 0, None), QueuedPageDecision::Backpressure);
  assert_eq!(decide_queued_page(2, 201, 0, Some(8_000)), QueuedPageDecision::RetryAfter(8_000));
}

#[test]
fn a_queue_that_shrank_below_the_counted_pages_ends_the_read() {
  assert_eq!(decide_queued_page(0, 0, 0, Some(1_000)), QueuedPageDecision::Count);
  assert_eq!(decide_queued_page(1, 100, 0, Some(1_000)), QueuedPageDecision::Count);
  assert_eq!(decide_queued_page(u32::MAX, 1, 0, Some(1_000)), QueuedPageDecision::Count);
}

#[test]
fn finishing_a_single_page_offsets_seen_runs_while_multi_page_never_undercounts() {
  // Single page: non-waiting runs on the sole response offset total_count.
  assert_eq!(finish_workflow_queued_runs(0, 1, 1, 0), Some(0));
  assert_eq!(finish_workflow_queued_runs(0, 100, 100, 0), Some(0));
  assert_eq!(finish_workflow_queued_runs(0, 4, 3, 1), Some(2));
  assert_eq!(finish_workflow_queued_runs(0, 1, 2, 2), Some(2));

  // Multi-page: departed non-waiting runs from page 1 must never offset total_count.
  assert_eq!(finish_workflow_queued_runs(1, 20, 100, 0), Some(20));
  assert_eq!(finish_workflow_queued_runs(1, 110, 110, 0), Some(110));
  assert_eq!(finish_workflow_queued_runs(1, 120, 120, 0), Some(120));
  assert_eq!(finish_workflow_queued_runs(1, 20, 100, 100), Some(100));
  assert_eq!(finish_workflow_queued_runs(1, 125, 120, 120), Some(125));
  assert_eq!(finish_workflow_queued_runs(1, 0, 100, 0), Some(0));

  // Overflow cases return None.
  assert_eq!(finish_workflow_queued_runs(0, u64::from(u32::MAX) + 1, 0, 0), None);
  assert_eq!(finish_workflow_queued_runs(1, u64::from(u32::MAX) + 1, 100, 0), None);
  assert_eq!(finish_workflow_queued_runs(0, u64::from(u32::MAX), 0, 1), None);
  assert_eq!(finish_workflow_queued_runs(1, u64::from(u32::MAX), 0, 1), Some(u32::MAX));
}
