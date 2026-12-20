// SPDX-License-Identifier: Apache-2.0
use super::Pages;
use serde_json::{json, Value};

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
}

#[test]
fn graphql_credentials_are_scoped_to_the_operation() {
  use super::{Credentials, LIST, READ, READY};
  use std::ffi::OsStr;

  for act in [false, true] {
    let auth = Credentials::new(act, "reader".into(), Some("writer".into())).unwrap();
    for query in [LIST, READ, READY] {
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
    }
  }
}

#[test]
fn act_requires_a_write_token_before_listing_drafts() {
  use super::{Credentials, Stop};
  for missing in [None, Some(String::new())] {
    assert!(matches!(Credentials::new(true, "reader".into(), missing.clone()), Err(Stop(..))));
    assert!(Credentials::new(false, "reader".into(), missing).is_ok());
  }
  assert!(matches!(Credentials::new(false, String::new(), None), Err(Stop(..))));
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
