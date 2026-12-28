// SPDX-License-Identifier: Apache-2.0
use super::{Failure, Pages};
use serde_json::{json, Value};
use std::ops::Range;

fn page(start: usize, end: usize, more: bool) -> Value {
  let nodes: Vec<_> = (start..end).map(|i| json!({"id":i.to_string()})).collect();
  json!({"nodes":nodes,"totalCount":101,"pageInfo":{"hasNextPage":more,"endCursor":"next"}})
}

#[test]
fn requires_complete_distinct_pages() {
  for last in [page(99, 100, false), page(100, 100, false), page(100, 101, true), page(100, 102, false)] {
    let mut pages = Pages::default();
    pages.append(&page(0, 100, true)).unwrap();
    assert!(pages.append(&last).is_err());
  }
  let mut pages = Pages::default();
  assert!(pages.append(&page(0, 100, false)).is_err());
  let mut pages = Pages::default();
  pages.append(&page(0, 100, true)).unwrap();
  pages.append(&page(100, 101, false)).unwrap();
  assert_eq!(pages.nodes.len(), 101);
  assert!(pages.next.is_none());
}

#[test]
fn a_new_hold_while_checks_are_paging_invalidates_the_read() {
  let mut labels = Pages::default();
  let mut empty = page(0, 0, false);
  empty["totalCount"] = json!(0);
  labels.append(&empty).unwrap();
  labels.append(&empty).unwrap();
  let mut changed = page(0, 1, false);
  changed["nodes"][0]["name"] = json!("merge-hold");
  changed["totalCount"] = json!(1);
  assert!(labels.append(&changed).is_err());

  // Same fail-closed pagination invariant applies to reviewThreads if a thread opens mid-read.
  let mut threads = Pages::default();
  threads.append(&empty).unwrap();
  threads.append(&empty).unwrap();
  let mut new_thread = page(0, 1, false);
  new_thread["nodes"][0]["isResolved"] = json!(false);
  new_thread["totalCount"] = json!(1);
  assert!(threads.append(&new_thread).is_err());
}

#[test]
fn graphql_credentials_are_scoped_to_the_operation() {
  use super::{Credentials, LIST, MQ_DEPTH, READ, READY};
  use std::ffi::OsStr;

  for act in [false, true] {
    let auth = Credentials::new(act, "reader".into(), Some("writer".into()), Some("runner-reader".into())).unwrap();
    for query in [LIST, MQ_DEPTH, READ, READY] {
      let command = auth.command(query);
      if query == READY && !act {
        assert!(matches!(command, Err(super::Stop(..))));
        continue;
      }
      let command = command.unwrap();
      let token = if query == READY { "writer" } else { "reader" };
      let env: std::collections::HashMap<_, _> = command.get_envs().collect();
      assert_eq!(env[OsStr::new("GH_TOKEN")], Some(OsStr::new(token)));
      assert_eq!(env[OsStr::new("DRAFT_READY_WRITE_TOKEN")], None);
      assert_eq!(env[OsStr::new("DRAFT_READY_READ_TOKEN")], None);
      assert_eq!(env[OsStr::new("DRAFT_READY_RUNNERS_TOKEN")], None);
    }
  }
}

#[test]
fn act_requires_a_write_token_before_listing_drafts() {
  use super::{Credentials, Stop};
  for missing in [None, Some(String::new())] {
    assert!(matches!(Credentials::new(true, "reader".into(), missing.clone(), None), Err(Stop(..))));
    assert!(Credentials::new(false, "reader".into(), missing, None).is_ok());
  }
  assert!(matches!(Credentials::new(false, String::new(), None, None), Err(Stop(..))));
}

#[test]
fn diagnostics_only_include_known_error_categories() {
  use super::{decode, Stop};
  let body = br#"{"errors":[{"type":"FORBIDDEN","message":"sensitive detail"}]}"#;
  assert_eq!(decode("read", false, body, b""), Err(Stop("read", "FORBIDDEN")));
  assert_eq!(decode("list", false, b"", b"gh: sensitive detail (HTTP 403)"), Err(Stop("list", "HTTP 403")));
}

#[test]
fn partial_forbidden_is_local_only_for_detail_reads() {
  use super::{decode, Skip, Stop};
  let body = br#"{"data":{"node":{"number":919}},"errors":[{"extensions":{"code":"FORBIDDEN"}}]}"#;
  assert_eq!(decode("read", false, body, b""), Err(Skip));
  for op in ["list", "promote"] {
    assert_eq!(decode(op, false, body, b""), Err(Stop(op, "FORBIDDEN")));
  }
  let mixed = br#"{"data":{"node":{}},"errors":[{"type":"FORBIDDEN"},{"type":"RATE_LIMITED"}]}"#;
  assert_eq!(decode("read", false, mixed, b""), Err(Stop("read", "RATE_LIMITED")));
}

#[test]
fn only_known_fields_reach_denial_diagnostics() {
  assert_eq!(super::denied_field(&json!(["node", "statusCheckRollup", "checkSuite", "app", "slug"])), "slug");
  assert_eq!(super::denied_field(&json!(["node", "reviewThreads"])), "reviewThreads");
  assert_eq!(super::denied_field(&json!(["node", "sensitive detail"])), "unknown field");
}

#[test]
fn read_timeouts_and_transient_errors_retry_with_bounded_exponential_backoff() {
  use super::{graphql_with_retry, Skip, Stop, TIMEOUT_EXIT_CODE};
  use std::time::Duration;

  let mut calls = 0usize;
  let mut sleeps = Vec::new();
  let ok = graphql_with_retry(
    "read",
    || {
      calls += 1;
      if calls < 3 {
        Ok((false, Some(TIMEOUT_EXIT_CODE), Vec::new(), Vec::new()))
      } else {
        Ok((true, Some(0), br#"{"data":{"ok":true}}"#.to_vec(), Vec::new()))
      }
    },
    |d| sleeps.push(d),
  );
  assert_eq!(ok, Ok(json!({"ok": true})));
  assert_eq!(calls, 3);
  assert_eq!(sleeps, vec![Duration::from_millis(1_000), Duration::from_millis(2_000)]);

  // Exhausting all 3 attempts returns Skip after exactly two backoff waits (1s, 2s).
  let mut exhausted_sleeps = Vec::new();
  let err = graphql_with_retry(
    "list",
    || Ok((false, Some(1), Vec::new(), b"gh: HTTP 503 Service Unavailable".to_vec())),
    |d| exhausted_sleeps.push(d),
  );
  assert_eq!(err, Err(Skip));
  assert_eq!(exhausted_sleeps, vec![Duration::from_millis(1_000), Duration::from_millis(2_000)]);

  // Promote mutations never retry on timeout, and Stop errors fail immediately.
  let mut promote_calls = 0usize;
  let promote_err = graphql_with_retry(
    "promote",
    || {
      promote_calls += 1;
      Ok((false, Some(TIMEOUT_EXIT_CODE), Vec::new(), Vec::new()))
    },
    |_| panic!("promote must not sleep or retry"),
  );
  assert_eq!(promote_err, Err(Skip));
  assert_eq!(promote_calls, 1);

  let stop_err = graphql_with_retry(
    "read",
    || Ok((false, Some(1), Vec::new(), b"gh: HTTP 429 rate limit exceeded".to_vec())),
    |_| panic!("Stop error must not retry"),
  );
  assert_eq!(stop_err, Err(Stop("read", "HTTP 429")));
}

#[test]
fn rest_command_uses_read_token_and_read_query_omits_app_slug() {
  use super::{queued_runs_endpoint, Credentials, LIST, PR_RUNNERS_ENDPOINT_PREFIX, READ};
  use std::ffi::OsStr;

  assert!(!READ.contains("app{slug}"));
  assert!(READ.contains("workflowRun{event workflow{name}}"));
  assert!(READ.contains(
    "reviewThreads(first:100,after:$threads){totalCount pageInfo{hasNextPage endCursor} nodes{id isResolved}}"
  ));
  assert!(LIST.contains(r#"mergeQueue(branch:"main"){entries{totalCount}}"#));
  assert!(LIST.contains("reviewThreads(first:100){totalCount pageInfo{hasNextPage endCursor} nodes{isResolved}}"));
  assert!(LIST.contains("files(first:100){totalCount nodes{path}}"));
  assert!(LIST.contains("mergeable"));

  let auth = Credentials::new(true, "reader".into(), Some("writer".into()), Some("runner-reader".into())).unwrap();
  let cmd = auth.rest_command(&queued_runs_endpoint(".github/workflows/ci.yml", 0));
  let env: std::collections::HashMap<_, _> = cmd.get_envs().collect();
  assert_eq!(env[OsStr::new("GH_TOKEN")], Some(OsStr::new("reader")));
  assert_eq!(env[OsStr::new("DRAFT_READY_WRITE_TOKEN")], None);
  assert_eq!(env[OsStr::new("DRAFT_READY_READ_TOKEN")], None);
  assert_eq!(env[OsStr::new("DRAFT_READY_RUNNERS_TOKEN")], None);

  let runners_cmd = auth.rest_runners_command(&format!("{PR_RUNNERS_ENDPOINT_PREFIX}1"));
  let runners_env: std::collections::HashMap<_, _> = runners_cmd.get_envs().collect();
  assert_eq!(runners_env[OsStr::new("GH_TOKEN")], Some(OsStr::new("runner-reader")));
  assert_eq!(runners_env[OsStr::new("DRAFT_READY_WRITE_TOKEN")], None);
  assert_eq!(runners_env[OsStr::new("DRAFT_READY_READ_TOKEN")], None);
  assert_eq!(runners_env[OsStr::new("DRAFT_READY_RUNNERS_TOKEN")], None);

  // Without a dedicated runners token, fall back gracefully to the read token.
  let fallback_auth = Credentials::new(false, "reader".into(), None, Some("  ".into())).unwrap();
  let fallback_cmd = fallback_auth.rest_runners_command(&format!("{PR_RUNNERS_ENDPOINT_PREFIX}1"));
  let fallback_env: std::collections::HashMap<_, _> = fallback_cmd.get_envs().collect();
  assert_eq!(fallback_env[OsStr::new("GH_TOKEN")], Some(OsStr::new("reader")));
}

#[test]
fn rest_queued_runs_retries_transient_errors_with_bounded_exponential_backoff() {
  use super::{rest_with_retry, Stop, TIMEOUT_EXIT_CODE};
  use std::time::Duration;

  let mut calls = 0usize;
  let mut sleeps = Vec::new();
  let ok = rest_with_retry(
    "queued-runs",
    Some(0),
    || {
      calls += 1;
      if calls < 3 {
        Ok((false, Some(TIMEOUT_EXIT_CODE), Vec::new(), Vec::new()))
      } else {
        Ok((true, Some(0), br#"{"total_count":0,"workflow_runs":[]}"#.to_vec(), Vec::new()))
      }
    },
    |d| sleeps.push(d),
  );
  assert_eq!(ok, Ok(json!({"total_count": 0, "workflow_runs": []})));
  assert_eq!(calls, 3);
  assert_eq!(sleeps, vec![Duration::from_millis(1_000), Duration::from_millis(2_000)]);

  let mut exhausted_sleeps = Vec::new();
  let err = rest_with_retry(
    "queued-runs",
    Some(0),
    || Ok((false, Some(1), Vec::new(), b"gh: HTTP 503 Service Unavailable".to_vec())),
    |d| exhausted_sleeps.push(d),
  );
  assert_eq!(err, Err(Stop("queued-runs", "REST request failed")));
  assert_eq!(exhausted_sleeps, vec![Duration::from_millis(1_000), Duration::from_millis(2_000)]);

  let stop_err = rest_with_retry(
    "queued-runs",
    Some(0),
    || Ok((false, Some(1), Vec::new(), b"gh: HTTP 429 rate limit exceeded".to_vec())),
    |_| panic!("rate limit error must not retry"),
  );
  assert_eq!(stop_err, Err(Stop("queued-runs", "HTTP 429")));

  let not_found_err = rest_with_retry(
    "queued-runs",
    Some(0),
    || Ok((false, Some(1), Vec::new(), b"gh: HTTP 404 Not Found".to_vec())),
    |_| panic!("non-transient HTTP 404 must not retry"),
  );
  assert_eq!(not_found_err, Err(Stop("queued-runs", "REST request failed")));
}

#[test]
fn queued_runs_stop_after_five_inconsistent_responses_with_full_delays() {
  use super::rest_with_retry;
  use draft_ready::count_queued_heavy_runs;
  use std::time::Duration;

  let mut reads = 0;
  let mut waits = Vec::new();
  let result = rest_with_retry(
    "queued-runs",
    Some(0),
    || {
      reads += 1;
      assert!(reads <= 5, "inconsistent queued-runs responses must stop after five reads");
      Ok((true, Some(0), br#"{"total_count":2,"workflow_runs":[]}"#.to_vec(), Vec::new()))
    },
    |delay| waits.push(delay),
  );
  assert_eq!(reads, 5);
  assert_eq!(
    waits,
    [Duration::from_secs(1), Duration::from_secs(2), Duration::from_secs(4), Duration::from_secs(8)],
    "sleep_fn must receive the full queued-runs backoff"
  );
  let body = result.expect("an inconsistent list is a response, not a failure");
  assert_eq!(count_queued_heavy_runs(|_, _| Ok(body.clone())), Ok(None), "it must hold promotions without a failure");
}

#[test]
fn queued_page_and_transport_retries_use_one_budget() {
  use std::time::Duration;

  use super::{rest_with_retry, Stop, TIMEOUT_EXIT_CODE};

  let mut calls = 0usize;
  let mut sleeps = Vec::new();
  let result = rest_with_retry(
    "queued-runs",
    Some(0),
    || {
      calls += 1;
      if calls == 2 {
        Ok((true, Some(0), br#"{"total_count":2,"workflow_runs":[]}"#.to_vec(), Vec::new()))
      } else {
        Ok((false, Some(TIMEOUT_EXIT_CODE), Vec::new(), Vec::new()))
      }
    },
    |delay| sleeps.push(delay),
  );
  assert_eq!(result, Err(Stop("queued-runs", "REST request failed")));
  assert_eq!(calls, 3);
  assert_eq!(sleeps, [Duration::from_secs(1), Duration::from_secs(2)]);
}

#[test]
fn queued_runs_are_requested_per_heavy_workflow_and_page() {
  use super::queued_runs_endpoint;
  use draft_ready::count_queued_heavy_runs;

  let mut endpoints = Vec::new();
  let count = count_queued_heavy_runs(|workflow, pages_before| {
    endpoints.push(queued_runs_endpoint(workflow, pages_before));
    Ok(match (workflow, pages_before) {
      | (".github/workflows/ci.yml", 0) => queued_page_of(workflow, 0..100, 140),
      | (".github/workflows/ci.yml", 1) => queued_page_of(workflow, 100..140, 140),
      | (".github/workflows/quint-verify.yml", 0) => queued_page_of(workflow, 200..203, 3),
      | _ => json!({"total_count": 0, "workflow_runs": []}),
    })
  });
  assert_eq!(count, Ok(Some(143)));
  assert_eq!(
    endpoints,
    [
      "/repos/fraktor-io/fraktor-rs/actions/workflows/main-pr-ci.yml/runs?status=queued&per_page=100&page=1",
      "/repos/fraktor-io/fraktor-rs/actions/workflows/ci.yml/runs?status=queued&per_page=100&page=1",
      "/repos/fraktor-io/fraktor-rs/actions/workflows/ci.yml/runs?status=queued&per_page=100&page=2",
      "/repos/fraktor-io/fraktor-rs/actions/workflows/lean-verify.yml/runs?status=queued&per_page=100&page=1",
      "/repos/fraktor-io/fraktor-rs/actions/workflows/quint-verify.yml/runs?status=queued&per_page=100&page=1",
    ]
  );
}

fn queued_page_of(workflow: &str, ids: Range<u64>, total: u64) -> Value {
  queued_page_with_event(workflow, ids, total, "pull_request")
}

fn queued_page_with_event(workflow: &str, ids: Range<u64>, total: u64, event: &str) -> Value {
  let runs: Vec<_> = ids.map(|id| json!({"id": id, "path": workflow, "event": event})).collect();
  json!({"total_count": total, "workflow_runs": runs})
}

/// Counts when only `ci.yml` has queued runs, one body per page.
fn count_ci_pages(pages: &[Value]) -> (Result<Option<u32>, Failure>, u32) {
  let mut reads = 0;
  let count = draft_ready::count_queued_heavy_runs(|workflow, pages_before| {
    if workflow != ".github/workflows/ci.yml" {
      return Ok(json!({"total_count": 0, "workflow_runs": []}));
    }
    reads += 1;
    Ok(pages[pages_before as usize].clone())
  });
  (count, reads)
}

#[test]
fn queued_runs_are_counted_up_to_the_page_bound_and_hold_promotions_beyond_it() {
  let ci = ".github/workflows/ci.yml";
  let pages: Vec<_> = (0..5).map(|page| queued_page_of(ci, page * 100..(page + 1) * 100, 500)).collect();
  assert_eq!(count_ci_pages(&pages), (Ok(Some(500)), 5));

  assert_eq!(count_ci_pages(&[queued_page_of(ci, 0..100, 501)]), (Ok(None), 1), "page 1 already tells the length");
  let grows = [queued_page_of(ci, 0..100, 480), queued_page_of(ci, 100..200, 501)];
  assert_eq!(count_ci_pages(&grows), (Ok(None), 2));
}

#[test]
fn a_queue_that_moves_between_pages_is_never_undercounted() {
  let ci = ".github/workflows/ci.yml";
  // Five runs joined the queue, so page 2 repeats the last five of page 1.
  let joined = [queued_page_of(ci, 0..100, 120), queued_page_of(ci, 95..120, 125)];
  assert_eq!(count_ci_pages(&joined), (Ok(Some(125)), 2));
  // The runs of page 1 left the queue before page 2 was read.
  let left = [queued_page_of(ci, 0..100, 120), json!({"total_count": 20, "workflow_runs": []})];
  assert_eq!(count_ci_pages(&left), (Ok(Some(100)), 2));
  // Departed merge-group runs on page 1 must not hide 20 remaining pull-request runs.
  let merge_groups_left =
    [queued_page_with_event(ci, 0..100, 120, "merge_group"), json!({"total_count": 20, "workflow_runs": []})];
  assert_eq!(count_ci_pages(&merge_groups_left), (Ok(Some(20)), 2));
  // Merge-group runs leaving page 1 while pull-request runs shift onto page 1 and merge-group runs
  // fill page 2 must still be counted conservatively rather than returning 0.
  let merge_groups_shifted =
    [queued_page_with_event(ci, 0..100, 120, "merge_group"), queued_page_with_event(ci, 100..110, 110, "merge_group")];
  assert_eq!(count_ci_pages(&merge_groups_shifted), (Ok(Some(110)), 2));
}

#[test]
fn queued_heavy_runs_counts_only_heavy_work_and_stops_on_broken_responses() {
  use super::{decode_rest, Stop};

  let body = json!({
    "total_count": 5,
    "workflow_runs": [
      {"id": 1, "path": ".github/workflows/main-pr-ci.yml", "name": "Main PR CI #2058"},
      {"id": 2, "path": ".github/workflows/ci.yml@refs/heads/main", "name": "CI hourly abc"},
      {"id": 3, "path": ".github/workflows/lean-verify.yml@main", "name": "Lean Verify"},
      {"id": 4, "path": ".github/workflows/quint-verify.yml@deadbeef", "name": "Quint Verify"},
      {"id": 5, "path": ".github/workflows/docs-ci.yml@refs/heads/main", "name": "Docs CI"}
    ]
  });
  let count = |body: Value| count_ci_pages(&[body]).0;
  assert_eq!(count(body), Ok(Some(4)));

  // GitHub counts and lists in separate queries: missing runs are counted conservatively as heavy.
  let race_fewer = json!({"total_count": 3, "workflow_runs": [{"id": 1, "path": ".github/workflows/docs-ci.yml"}]});
  assert_eq!(count(race_fewer), Ok(Some(2)));
  assert_eq!(count(queued_page_of(".github/workflows/ci.yml", 0..2, 1)), Ok(Some(2)));
  assert_eq!(count(json!({"total_count": 2, "workflow_runs": []})), Ok(None));

  for (body, reason) in [
    (json!({"workflow_runs": []}), "invalid total_count"),
    (json!({"total_count": 1}), "invalid workflow_runs"),
    (json!({"total_count": 1, "workflow_runs": [{"path": "p"}]}), "invalid queued run id"),
    (json!({"total_count": 1, "workflow_runs": [{"id": 1, "path": ""}]}), "invalid queued run path"),
    (
      json!({"total_count": 2, "workflow_runs": [{"id": 7, "path": "p"}, {"id": 7, "path": "p"}]}),
      "duplicate queued run id",
    ),
  ] {
    assert_eq!(count(body), Err(Stop("queued-runs", reason)));
  }

  assert_eq!(decode_rest("queued-runs", false, b"", b"gh: forbidden (HTTP 403)"), Err(Stop("queued-runs", "HTTP 403")));
  assert_eq!(decode_rest("queued-runs", false, b"{}", b""), Err(Stop("queued-runs", "REST request failed")));
  assert_eq!(decode_rest("queued-runs", true, b"[]", b""), Err(Stop("queued-runs", "invalid JSON response")));
}

#[test]
fn merge_queue_depth_parses_null_as_zero_and_fails_closed_on_malformed() {
  use super::Stop;
  use draft_ready::parse_merge_queue_depth;

  assert_eq!(parse_merge_queue_depth(&json!({"mergeQueue": null})), Ok(0));
  assert_eq!(parse_merge_queue_depth(&json!({"mergeQueue": {"entries": {"totalCount": 0}}})), Ok(0));
  assert_eq!(parse_merge_queue_depth(&json!({"mergeQueue": {"entries": {"totalCount": 5}}})), Ok(5));
  assert_eq!(parse_merge_queue_depth(&json!({})), Err(Stop("list", "missing mergeQueue")));
  assert_eq!(
    parse_merge_queue_depth(&json!({"mergeQueue": {"entries": {}}})),
    Err(Stop("list", "invalid mergeQueue.entries.totalCount"))
  );
  assert_eq!(
    parse_merge_queue_depth(&json!({"mergeQueue": {"entries": {"totalCount": 4294967296u64}}})),
    Err(Stop("list", "mergeQueue.entries.totalCount overflow"))
  );
}

#[test]
fn pr_runner_pages_filters_fraktor_pr_online_paginates_and_fails_closed() {
  use super::{rest_with_retry, Stop, TIMEOUT_EXIT_CODE};
  use draft_ready::{PrRunnerCounts, RunnerPages};
  use std::time::Duration;

  let mut empty = RunnerPages::default();
  assert_eq!(empty.append(&json!({"total_count": 0, "runners": []})), Ok(false));
  assert_eq!(empty.counts(), PrRunnerCounts { online: 0, busy: 0 });

  // Multi-page pagination: 100 runners on page 1 + 2 on page 2.
  let mut p1_runners = Vec::with_capacity(100);
  for id in 1..=100u64 {
    let label = if id <= 4 { "fraktor-pr" } else { "fraktor-mq" };
    let status = if id == 4 { "offline" } else { "online" };
    let busy = id == 1;
    p1_runners.push(json!({"id": id, "status": status, "busy": busy, "labels": [{"name": label}]}));
  }
  let p2_runners = vec![
    json!({"id": 101, "status": "ONLINE", "busy": false, "labels": [{"name": "FRAKTOR-PR"}]}),
    json!({"id": 102, "status": "online", "busy": true, "labels": [{"name": "fraktor-pr"}]}),
  ];
  let mut multi = RunnerPages::default();
  assert_eq!(multi.append(&json!({"total_count": 102, "runners": p1_runners})), Ok(true));
  assert_eq!(multi.append(&json!({"total_count": 102, "runners": p2_runners})), Ok(false));
  // Page 1: id 1 (online+busy), id 2,3 (online+free), id 4 (offline -> ignored).
  // Page 2: id 101 (online+free), id 102 (online+busy). Total online=5, busy=2.
  assert_eq!(multi.counts(), PrRunnerCounts { online: 5, busy: 2 });

  // Short page before reaching total_count fails closed.
  let mut short = RunnerPages::default();
  assert_eq!(
    short.append(&json!({
      "total_count": 2,
      "runners": [{"id": 1, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}]
    })),
    Err(Stop("pr-runners", "incomplete runner pages"))
  );

  // Duplicate runner id fails closed.
  let mut dup = RunnerPages::default();
  assert_eq!(
    dup.append(&json!({
      "total_count": 2,
      "runners": [
        {"id": 9, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]},
        {"id": 9, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}
      ]
    })),
    Err(Stop("pr-runners", "duplicate runner id"))
  );

  // Changing total_count between pages fails closed.
  let mut drifted = RunnerPages::default();
  assert_eq!(drifted.append(&json!({"total_count": 101, "runners": p1_runners})), Ok(true));
  assert_eq!(
    drifted.append(&json!({
      "total_count": 102,
      "runners": [{"id": 101, "status": "online", "busy": false, "labels": [{"name": "fraktor-pr"}]}]
    })),
    Err(Stop("pr-runners", "runner total_count changed during pagination"))
  );

  // Transient pr-runners failures retry with bounded exponential backoff, while 403 stops immediately.
  let mut calls = 0usize;
  let mut sleeps = Vec::new();
  let ok = rest_with_retry(
    "pr-runners",
    None,
    || {
      calls += 1;
      if calls < 2 {
        Ok((false, Some(TIMEOUT_EXIT_CODE), Vec::new(), Vec::new()))
      } else {
        Ok((true, Some(0), br#"{"total_count":0,"runners":[]}"#.to_vec(), Vec::new()))
      }
    },
    |d| sleeps.push(d),
  );
  assert_eq!(ok, Ok(json!({"total_count": 0, "runners": []})));
  assert_eq!(calls, 2);
  assert_eq!(sleeps, vec![Duration::from_millis(1_000)]);

  let denied = rest_with_retry(
    "pr-runners",
    None,
    || Ok((false, Some(1), Vec::new(), b"gh: Resource not accessible by integration (HTTP 403)".to_vec())),
    |_| panic!("HTTP 403 must not retry"),
  );
  assert_eq!(denied, Err(Stop("pr-runners", "HTTP 403")));
}

fn read_node_with_threads(review_threads: Value) -> Value {
  json!({
    "node": {
      "id": "PR_1",
      "number": 1,
      "state": "OPEN",
      "mergeable": "MERGEABLE",
      "isDraft": false,
      "isInMergeQueue": false,
      "baseRefName": "main",
      "headRefOid": "abc",
      "headRepository": {"nameWithOwner": "fraktor-io/fraktor-rs"},
      "timelineItems": {"nodes": []},
      "reviewThreads": review_threads,
      "labels": {"totalCount": 0, "pageInfo": {"hasNextPage": false}, "nodes": []},
      "commits": {"nodes": [{"commit": {"oid": "abc", "statusCheckRollup": null}}]}
    }
  })
}

#[test]
fn read_pages_paginates_review_threads_and_fails_closed_on_truncation() {
  use super::{read_pages, Skip};

  let p1_nodes: Vec<_> = (0..100).map(|i| json!({"id": format!("t{i}"), "isResolved": true})).collect();
  let p1 = json!({"totalCount": 101, "pageInfo": {"hasNextPage": true, "endCursor": "c1"}, "nodes": p1_nodes});
  let p2_unresolved = json!({
    "totalCount": 101,
    "pageInfo": {"hasNextPage": false, "endCursor": "c2"},
    "nodes": [{"id": "t100", "isResolved": false}]
  });
  let p2_resolved = json!({
    "totalCount": 101,
    "pageInfo": {"hasNextPage": false, "endCursor": "c2"},
    "nodes": [{"id": "t100", "isResolved": true}]
  });

  // Unresolved thread on page 2 is fetched and preserved in Snapshot.threads.
  let mut cursors = Vec::new();
  let snap = read_pages("PR_1", |labels, checks, threads| {
    assert_eq!(labels, None);
    assert_eq!(checks, None);
    cursors.push(threads.map(str::to_owned));
    match threads {
      | None => Ok(read_node_with_threads(p1.clone())),
      | Some("c1") => Ok(read_node_with_threads(p2_unresolved.clone())),
      | other => panic!("unexpected cursor: {other:?}"),
    }
  })
  .unwrap();
  assert_eq!(cursors, vec![None, Some("c1".into())]);
  assert_eq!(snap.threads.len(), 101);
  assert_eq!(snap.threads["t100"]["isResolved"], false);

  // All threads resolved across 2 pages succeeds with all 101 threads marked resolved.
  let resolved_snap = read_pages("PR_1", |_, _, threads| match threads {
    | None => Ok(read_node_with_threads(p1.clone())),
    | Some("c1") => Ok(read_node_with_threads(p2_resolved.clone())),
    | other => panic!("unexpected cursor: {other:?}"),
  })
  .unwrap();
  assert_eq!(resolved_snap.threads.len(), 101);
  assert!(resolved_snap.threads.values().all(|t| t["isResolved"] == true));

  // Missing pageInfo, truncated totalCount without hasNextPage, or missing endCursor fails closed with Skip.
  for bad in [
    json!({"totalCount": 101, "nodes": p1_nodes}),
    json!({"totalCount": 101, "pageInfo": {"hasNextPage": false}, "nodes": p1_nodes}),
    json!({"totalCount": 101, "pageInfo": {"hasNextPage": true}, "nodes": p1_nodes}),
  ] {
    let err = read_pages("PR_1", |_, _, _| Ok(read_node_with_threads(bad.clone())));
    assert_eq!(err, Err(Skip));
  }
}
