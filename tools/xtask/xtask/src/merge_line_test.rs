// SPDX-License-Identifier: Apache-2.0
//! Comprehensive unit and GitHub adaptor tests for `xtask merge-line` (ported from
//! `scripts/merge_line_test.py` plus pre-write head revalidation, retry backoff, and CodeQL
//! optionality tests).
use std::{
  collections::{BTreeMap, BTreeSet},
  env,
  time::{Duration, Instant},
};

use merge_line_domain::{CheckRollup, MergeStateStatus, MergeableState, Mode, ReviewStatus, SnapshotEvidence, Stage};
use serde_json::{json, Value};

use super::{
  checks::{coderabbit_state, ejection, required_checks, to_pull},
  graphql::{apply, armed_files, conflict_noted, read_line, required_names, GhRunner, RetryingRunner, Runner},
  parse_args, run_with_runner, CliOptions,
  time::{format_utc_rfc3339, parse_rfc3339_secs},
  types::{
    base_candidates, conflict_comment, decide, overlaps, parse_merge_state, parse_mergeable, summary, Action,
    ActionKind, Line, Pull, ReviewGate,
  },
};

const REPO: &str = "o/r";
const READY: &str = "2026-12-15T07:00:00Z";
const EJECTED_AT: &str = "2026-12-15T08:00:00Z";

fn required_set() -> BTreeSet<String> {
  ["CI Gate", "Lean Gate"].into_iter().map(str::to_owned).collect()
}

fn head_sha(n: u64) -> String {
  format!("{n:040}")
}

fn complete_evidence() -> SnapshotEvidence {
  SnapshotEvidence {
    readable: true,
    head_matches_list: true,
    head_matches_commit: true,
    head_stable_across_pages: true,
    checks_total: 2,
    checks_received: 2,
    checks_has_next_page: false,
    checks_ids_unique: true,
    threads_total: 0,
    threads_received: 0,
    threads_has_next_page: false,
    threads_ids_unique: true,
    threads_confirmed: true,
    labels_complete: true,
  }
}

fn pr(n: u64) -> Pull {
  Pull {
    number: n,
    head: head_sha(n),
    created_at: format!("2026-12-15T00:{n:02}:00Z"),
    bug: false,
    lines: 0,
    hold: false,
    checks: CheckRollup::Success,
    unresolved: 0,
    current: true,
    mergeable_raw: "MERGEABLE".into(),
    mergeable: MergeableState::Mergeable,
    merge_state_raw: "CLEAN".into(),
    merge_state: MergeStateStatus::Clean,
    auto_merge: false,
    armed_at: String::new(),
    in_queue: false,
    ejection: None,
    ejected_label: false,
    conflict_noted: false,
    review: ReviewGate::default(),
    evidence: complete_evidence(),
  }
}

fn with_mergeable(mut p: Pull, raw: &str) -> Pull {
  p.mergeable = parse_mergeable(raw);
  p.mergeable_raw = raw.into();
  p
}

fn with_merge_state(mut p: Pull, raw: &str) -> Pull {
  p.merge_state = parse_merge_state(raw);
  p.merge_state_raw = raw.into();
  p
}

fn acts(pulls: &[Pull], stage: Stage) -> Vec<(ActionKind, u64)> {
  decide(pulls, &[], stage).actions.into_iter().map(|a| (a.kind, a.pr)).collect()
}

fn run_check(conclusion: Option<&str>, status: &str, name: &str) -> Value {
  json!({
    "__typename": "CheckRun",
    "name": name,
    "status": status,
    "conclusion": conclusion,
  })
}

fn both_gates(conclusion: Option<&str>, status: &str) -> Vec<Value> {
  let mut ci = run_check(conclusion, status, "CI Gate");
  ci["databaseId"] = json!(1);
  let mut lean = run_check(conclusion, status, "Lean Gate");
  lean["databaseId"] = json!(2);
  vec![ci, lean]
}

fn run_at(
  conclusion: Option<&str>,
  status: &str,
  started: Option<&str>,
  completed: Option<&str>,
  run_id: i64,
) -> Vec<Value> {
  let mut ci = run_check(conclusion, status, "CI Gate");
  ci["startedAt"] = json!(started);
  ci["completedAt"] = json!(completed);
  ci["databaseId"] = json!(run_id);
  let mut lean = run_check(Some("SUCCESS"), "COMPLETED", "Lean Gate");
  lean["databaseId"] = json!(3);
  vec![ci, lean]
}

fn status_at(state: &str, created: &str) -> Value {
  json!({
    "__typename": "StatusContext",
    "context": "CI Gate",
    "state": state,
    "createdAt": created,
  })
}

fn removed(at: &str, reason: &str) -> Value {
  json!({ "createdAt": at, "reason": reason })
}

fn queue_history(truncated: bool, removals: &[Value]) -> Value {
  json!({ "pageInfo": { "hasPreviousPage": truncated }, "nodes": removals })
}

fn commit_with_suites(created: &[&str]) -> Value {
  let nodes: Vec<Value> = created.iter().map(|at| json!({ "createdAt": at })).collect();
  json!({ "checkSuites": { "totalCount": nodes.len(), "nodes": nodes } })
}

fn pr_node(
  n: u64,
  checks: Vec<Value>,
  labels: &[&str],
  threads: &[bool],
  queued: bool,
  auto_merge: bool,
  total_override: Option<usize>,
) -> Value {
  let total = total_override.unwrap_or(checks.len());
  let check_nodes: Vec<Value> = checks
    .into_iter()
    .enumerate()
    .map(|(i, mut c)| {
      if c.get("id").is_none() {
        c["id"] = json!(format!("check-{i}"));
      }
      c
    })
    .collect();
  let label_nodes: Vec<Value> = labels.iter().map(|name| json!({ "name": name })).collect();
  let thread_nodes: Vec<Value> =
    threads.iter().enumerate().map(|(i, &res)| json!({ "id": format!("thread-{i}"), "isResolved": res })).collect();
  let auto_req = if auto_merge { json!({ "enabledAt": "2026-12-15T07:00:00Z" }) } else { Value::Null };
  json!({
    "id": format!("PR_{n}"),
    "number": n,
    "headRefOid": head_sha(n),
    "createdAt": format!("2026-12-15T00:{n:02}:00Z"),
    "additions": 30,
    "deletions": 12,
    "mergeable": "MERGEABLE",
    "mergeStateStatus": "CLEAN",
    "isInMergeQueue": queued,
    "autoMergeRequest": auto_req,
    "labels": { "totalCount": label_nodes.len(), "nodes": label_nodes },
    "lastForcePush": { "nodes": [] },
    "reviews": { "nodes": [] },
    "reviewThreads": {
      "totalCount": thread_nodes.len(),
      "nodes": thread_nodes,
      "pageInfo": { "hasNextPage": false, "endCursor": Value::Null }
    },
    "queueRemovals": queue_history(false, &[]),
    "ready": { "nodes": [] },
    "commits": {
      "nodes": [{
        "commit": {
          "oid": head_sha(n),
          "statusCheckRollup": {
            "contexts": {
              "totalCount": total,
              "nodes": check_nodes,
              "pageInfo": { "hasNextPage": false, "endCursor": Value::Null }
            }
          }
        }
      }]
    }
  })
}

fn listed(n: u64, draft: bool, fork: bool, queued: bool) -> Value {
  json!({
    "number": n,
    "headRefOid": head_sha(n),
    "isDraft": draft,
    "isCrossRepository": fork,
    "isInMergeQueue": queued,
  })
}

fn list_page(nodes: Vec<Value>, after: Option<&str>) -> Value {
  json!({
    "data": {
      "repository": {
        "pullRequests": {
          "pageInfo": { "hasNextPage": after.is_some(), "endCursor": after },
          "nodes": nodes
        }
      }
    }
  })
}

fn status_rule(contexts: &[&str]) -> Value {
  let checks: Vec<Value> = contexts.iter().map(|name| json!({ "context": name, "integration_id": 15368 })).collect();
  json!({ "type": "required_status_checks", "parameters": { "required_status_checks": checks } })
}

#[derive(Clone)]
enum RouteVal {
  Json(Value),
  Raw(String),
  Err(String),
}

struct FakeGh {
  routes: Vec<(String, RouteVal)>,
  calls: Vec<Vec<String>>,
}

impl FakeGh {
  fn new(routes: Vec<(&str, RouteVal)>) -> Self {
    Self { routes: routes.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(), calls: Vec::new() }
  }

  fn set(&mut self, key: &str, val: RouteVal) {
    if let Some((_, existing)) = self.routes.iter_mut().find(|(k, _)| k == key) {
      *existing = val;
    } else {
      self.routes.push((key.to_owned(), val));
    }
  }

  fn prepend(&mut self, key: &str, val: RouteVal) {
    self.routes.insert(0, (key.to_owned(), val));
  }

  fn route_json_mut(&mut self, key: &str) -> &mut Value {
    match &mut self.routes.iter_mut().find(|(k, _)| k == key).unwrap().1 {
      | RouteVal::Json(v) => v,
      | _ => panic!("route {key} is not JSON"),
    }
  }
}

impl Runner for FakeGh {
  fn run(&mut self, args: &[String]) -> Result<String, String> {
    self.calls.push(args.to_vec());
    let line = args.join(" ");
    for (key, value) in &self.routes {
      if line.contains(key.as_str()) {
        return match value {
          | RouteVal::Json(v) => Ok(v.to_string()),
          | RouteVal::Raw(s) => Ok(s.clone()),
          | RouteVal::Err(e) => Err(e.clone()),
        };
      }
    }
    Ok(json!({ "data": {} }).to_string())
  }
}

fn base_fake(first: Option<Value>, fork_queued: bool) -> FakeGh {
  let nodes = [
    listed(1, false, false, false),
    listed(2, false, false, false),
    listed(3, true, false, false),
    listed(4, false, true, fork_queued),
  ];
  let p1 = first
    .unwrap_or_else(|| pr_node(1, both_gates(Some("SUCCESS"), "COMPLETED"), &["bug"], &[true], false, false, None));
  let p2 = pr_node(2, both_gates(None, "IN_PROGRESS"), &["merge-hold"], &[], false, true, None);
  FakeGh::new(vec![
    ("cursor=c1", RouteVal::Json(list_page(nodes[2..].to_vec(), None))),
    ("pullRequests(states:OPEN", RouteVal::Json(list_page(nodes[..2].to_vec(), Some("c1")))),
    ("p1:pullRequest", RouteVal::Json(json!({ "data": { "repository": { "p1": p1, "p2": p2 } } }))),
    (&format!("{REPO}/branches/main"), RouteVal::Json(json!(["CI Gate", "Lean Gate"]))),
    (&format!("{REPO}/rules/branches/main"), RouteVal::Json(json!([[]]))),
    ("commits/main", RouteVal::Json(json!({ "sha": "m".repeat(40) }))),
    ("compare/", RouteVal::Json(json!({ "behind_by": 0 }))),
  ])
}

fn bot_line(checks: Vec<Value>) -> FakeGh {
  let stamp = "2026-12-15T16:00:00Z";
  let runs: Vec<Value> = checks
    .into_iter()
    .map(|mut c| {
      c["checkSuite"] = json!({ "createdAt": stamp });
      c
    })
    .collect();
  let mut all = both_gates(Some("SUCCESS"), "COMPLETED");
  all.extend(runs.clone());
  let mut fake = base_fake(Some(pr_node(1, all, &[], &[], false, false, None)), false);
  for check in &runs {
    let run_id = check["databaseId"].as_i64().unwrap();
    let name = check["name"].as_str().unwrap();
    let slug = if name == "Cursor Bugbot" { "cursor" } else { "coderabbitai" };
    fake.set(
      &format!("repos/{REPO}/check-runs/{run_id}"),
      RouteVal::Json(json!({ "id": run_id, "head_sha": head_sha(1), "name": name, "app": { "slug": slug } })),
    );
  }
  fake
}

fn paged_checks_fake() -> FakeGh {
  let mut first_checks = vec![run_check(Some("SUCCESS"), "COMPLETED", "Optional"); 99];
  first_checks.push(both_gates(Some("SUCCESS"), "COMPLETED").remove(1));
  let mut first = pr_node(1, first_checks, &[], &[], false, false, Some(108));
  first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["pageInfo"] =
    json!({ "hasNextPage": true, "endCursor": "next-checks" });

  let mut last_checks = vec![run_check(Some("SUCCESS"), "COMPLETED", "Optional"); 7];
  last_checks.push(both_gates(Some("SUCCESS"), "COMPLETED").remove(0));
  let mut last = pr_node(1, last_checks, &[], &[], false, false, Some(108));
  let end_nodes =
    last["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"].as_array_mut().unwrap();
  for (i, node) in end_nodes.iter_mut().enumerate() {
    node["id"] = json!(format!("check-{}", 100 + i));
  }
  let mut fake = base_fake(Some(first), false);
  fake.prepend("cursor=next-checks", RouteVal::Json(json!({ "data": { "repository": { "pullRequest": last } } })));
  fake
}

fn paged_threads_fake() -> FakeGh {
  let mut first = pr_node(1, both_gates(Some("SUCCESS"), "COMPLETED"), &[], &[true; 100], false, false, None);
  first["reviewThreads"]["totalCount"] = json!(101);
  first["reviewThreads"]["pageInfo"] = json!({ "hasNextPage": true, "endCursor": "more-threads" });
  let mut last = pr_node(1, vec![], &[], &[false], false, false, None);
  last["reviewThreads"]["totalCount"] = json!(101);
  last["reviewThreads"]["nodes"][0]["id"] = json!("thread-100");
  let first_clone = first.clone();
  let mut fake = base_fake(Some(first), false);
  fake.prepend(
    "pullRequest(number:1){number headRefOid reviewThreads",
    RouteVal::Json(json!({ "data": { "repository": { "pullRequest": first_clone } } })),
  );
  fake.prepend("cursor=more-threads", RouteVal::Json(json!({ "data": { "repository": { "pullRequest": last } } })));
  fake
}

fn assert_act_fails_without_writes(fake: &mut FakeGh, expected_err: &str) {
  let opts = parse_args(&[
    "--repo".into(),
    REPO.into(),
    "--mode".into(),
    "act".into(),
    "--now".into(),
    "2026-12-15T16:30:00Z".into(),
  ])
  .unwrap();
  let err = match run_with_runner(&opts, fake) {
    | Ok(report) => report.all_errors().join("; "),
    | Err(err) => err,
  };
  assert!(err.contains(expected_err), "expected error containing `{expected_err}`, got `{err}`");
  let pulls_prefix = format!("repos/{REPO}/pulls/");
  assert!(
    !fake.calls.iter().any(|c| {
      c.iter().any(|a| {
        a.contains("enablePullRequestAutoMerge")
          || a == "POST"
          || a == "PUT"
          || a == "DELETE"
          || (a.starts_with(&pulls_prefix) && !a.ends_with("/files?per_page=100"))
      })
    }),
    "unexpected mutation or head-revalidation calls: {:?}",
    fake.calls
  );
}

#[test]
fn ordering_bug_lines_created_at_and_number() {
  let mut p4 = pr(4);
  p4.bug = true;
  let mut p2 = pr(2);
  p2.bug = true;
  assert_eq!(decide(&[pr(3), pr(1), p4, p2], &[], Stage::Serial).order, vec![2, 4, 1, 3]);

  let mut l1 = pr(1);
  l1.lines = 10;
  let mut l2 = pr(2);
  l2.lines = 900;
  let mut l3 = pr(3);
  l3.lines = 900;
  let mut l4 = pr(4);
  l4.bug = true;
  l4.lines = 1;
  assert_eq!(decide(&[l1, l2, l3, l4], &[], Stage::Serial).order, vec![4, 2, 3, 1]);

  let mut bug9 = pr(9);
  bug9.bug = true;
  assert_eq!(acts(&[pr(1), bug9], Stage::Serial), vec![(ActionKind::Arm, 9)]);
}

#[test]
fn serial_stage_auto_merge_skips_and_update_branch() {
  let d = decide(&[pr(1), pr(2), pr(3)], &[], Stage::Serial);
  assert_eq!(d.actions, vec![Action { kind: ActionKind::Arm, pr: 1, head: head_sha(1), reason: String::new() }]);

  let mut queued = pr(1);
  queued.in_queue = true;
  let d = decide(&[queued, pr(2)], &[], Stage::Serial);
  assert!(d.actions.is_empty());
  assert!(d.waits[0].contains("#1"));

  let mut auto1 = pr(1);
  auto1.auto_merge = true;
  auto1.armed_at = "2026-12-15T07:00:00Z".into();
  let d = decide(&[auto1, pr(2)], &[], Stage::Serial);
  assert!(d.actions.is_empty());
  assert!(d.waits.contains(&"#1 already carries auto-merge (since 2026-12-15T07:00:00Z)".to_owned()));

  let d = decide(&[with_mergeable(pr(1), "UNKNOWN"), pr(2)], &[], Stage::Serial);
  assert_eq!(d.actions.iter().map(|a| (a.kind, a.pr)).collect::<Vec<_>>(), vec![(ActionKind::Arm, 2)]);
  assert!(d.waits.contains(&"#1 waits: GitHub reports it UNKNOWN/CLEAN".to_owned()));

  let d = decide(&[with_merge_state(pr(1), "BLOCKED"), with_merge_state(pr(2), "BLOCKED")], &[], Stage::Serial);
  assert!(d.actions.is_empty());
  assert!(d.waits.contains(&"#1 waits: GitHub reports it MERGEABLE/BLOCKED".to_owned()));

  assert!(decide(&[], &[], Stage::Serial).actions.is_empty());

  let mut held1 = pr(1);
  held1.hold = true;
  let mut held2 = pr(2);
  held2.hold = true;
  held2.current = false;
  assert_eq!(acts(&[held1, held2, pr(3)], Stage::Serial), vec![(ActionKind::Arm, 3)]);

  let mut unres = pr(1);
  unres.unresolved = 2;
  assert_eq!(acts(&[unres, pr(2)], Stage::Serial), vec![(ActionKind::Arm, 2)]);

  let mut failed = pr(1);
  failed.checks = CheckRollup::Failure;
  assert_eq!(acts(&[failed, pr(2)], Stage::Serial), vec![(ActionKind::Arm, 2)]);

  assert_eq!(acts(&[with_mergeable(pr(1), "CONFLICTING"), pr(2)], Stage::Serial), vec![(ActionKind::Arm, 2)]);

  let mut pending = pr(1);
  pending.checks = CheckRollup::Pending;
  let d = decide(&[pending, pr(2)], &[], Stage::Serial);
  assert_eq!(d.actions, vec![Action { kind: ActionKind::Arm, pr: 2, head: head_sha(2), reason: String::new() }]);
  assert!(d.waits.contains(&"#1 skipped: required checks are pending".to_owned()));

  let mut b1 = pr(1);
  b1.current = false;
  let mut b2 = pr(2);
  b2.current = false;
  let mut b3 = pr(3);
  b3.current = false;
  assert_eq!(
    acts(&[b1.clone(), b2.clone(), b3.clone()], Stage::Serial),
    vec![(ActionKind::UpdateBranch, 1), (ActionKind::UpdateBranch, 2)]
  );

  let mut b2p = b2.clone();
  b2p.checks = CheckRollup::Pending;
  assert_eq!(acts(&[b1.clone(), b2p], Stage::Serial), vec![(ActionKind::UpdateBranch, 1)]);

  let mut a2 = pr(2);
  a2.auto_merge = true;
  let mut p3 = pr(3);
  p3.checks = CheckRollup::Pending;
  let mut b4 = pr(4);
  b4.current = false;
  let mut b5 = pr(5);
  b5.current = false;
  assert_eq!(
    acts(&[b1.clone(), a2, p3, b4, b5], Stage::Serial),
    vec![(ActionKind::UpdateBranch, 1), (ActionKind::UpdateBranch, 4)]
  );
  assert_eq!(
    acts(&[b1.clone(), pr(2), b3], Stage::Serial),
    vec![(ActionKind::Arm, 2), (ActionKind::UpdateBranch, 1), (ActionKind::UpdateBranch, 3)]
  );
  let mut q1 = pr(1);
  q1.in_queue = true;
  assert!(acts(&[q1, b2], Stage::Serial).is_empty());

  let mut u1 = pr(1);
  u1.unresolved = 1;
  let mut pend3 = pr(3);
  pend3.checks = CheckRollup::Pending;
  let mut h4 = pr(4);
  h4.hold = true;
  assert_eq!(base_candidates(&[u1, pr(2), pend3, h4, pr(5)], &[], Stage::Serial), vec![2, 5]);
  let mut q1b = pr(1);
  q1b.in_queue = true;
  assert!(base_candidates(&[q1b, pr(2)], &[], Stage::Serial).is_empty());
}

#[test]
fn parallel_stage_ejection_overlaps_and_idempotency() {
  let mut l1 = pr(1);
  l1.lines = 50;
  let mut b2 = pr(2);
  b2.bug = true;
  let d = decide(&[pr(3), l1, b2], &[], Stage::Parallel);
  assert_eq!(
    d.actions,
    vec![
      Action { kind: ActionKind::Arm, pr: 2, head: head_sha(2), reason: String::new() },
      Action { kind: ActionKind::Arm, pr: 1, head: head_sha(1), reason: String::new() },
      Action { kind: ActionKind::Arm, pr: 3, head: head_sha(3), reason: String::new() },
    ]
  );

  let mut p1 = pr(1);
  p1.hold = true;
  let mut p2 = pr(2);
  p2.checks = CheckRollup::Failure;
  let mut p3 = pr(3);
  p3.checks = CheckRollup::Pending;
  let p4 = with_mergeable(pr(4), "CONFLICTING");
  let mut p5 = pr(5);
  p5.unresolved = 1;
  let d = decide(&[p1, p2, p3, p4, p5, pr(6), pr(7)], &[], Stage::Parallel);
  assert_eq!(
    d.actions.iter().map(|a| (a.kind, a.pr)).collect::<Vec<_>>(),
    vec![(ActionKind::Arm, 6), (ActionKind::Arm, 7), (ActionKind::CommentConflict, 4)]
  );
  for n in 1..=5 {
    assert!(d.waits.iter().any(|w| w.starts_with(&format!("#{n} skipped"))));
  }

  let mut behind = pr(1);
  behind.current = false;
  assert_eq!(acts(&[behind], Stage::Parallel), vec![(ActionKind::Arm, 1)]);

  let mut q1 = pr(1);
  q1.in_queue = true;
  q1.auto_merge = true;
  let mut b3 = pr(3);
  b3.current = false;
  let d = decide(&[q1.clone(), pr(2), b3], &[9], Stage::Parallel);
  assert_eq!(
    d.actions.iter().map(|a| (a.kind, a.pr)).collect::<Vec<_>>(),
    vec![(ActionKind::Arm, 2), (ActionKind::Arm, 3)]
  );
  assert!(d.waits.contains(&"#1 is in the merge queue".to_owned()));
  assert!(base_candidates(&[q1, pr(2)], &[9], Stage::Parallel).is_empty());

  let mut noted = with_mergeable(pr(1), "CONFLICTING");
  noted.conflict_noted = true;
  assert!(acts(&[noted], Stage::Parallel).is_empty());

  let mut ej = pr(1);
  ej.ejection = Some(format!("the merge queue removed this head with a failure at {EJECTED_AT}"));
  let d = decide(&[ej.clone(), pr(2)], &[], Stage::Parallel);
  assert_eq!(
    d.actions.iter().map(|a| (a.kind, a.pr)).collect::<Vec<_>>(),
    vec![(ActionKind::Arm, 2), (ActionKind::LabelEjected, 1)]
  );
  assert!(d.waits.contains(&format!(
    "#1 skipped: the merge queue removed this head with a failure at {EJECTED_AT}; waits for a new push"
  )));

  let mut ej_labelled = ej.clone();
  ej_labelled.ejected_label = true;
  assert!(acts(&[ej_labelled.clone()], Stage::Parallel).is_empty());

  let mut recovered = pr(1);
  recovered.ejected_label = true;
  assert_eq!(acts(&[recovered.clone()], Stage::Parallel), vec![(ActionKind::Arm, 1), (ActionKind::UnlabelEjected, 1)]);
  assert_eq!(acts(&[ej_labelled, recovered], Stage::Serial), vec![(ActionKind::Arm, 1)]);

  let mut files = BTreeMap::new();
  files.insert(3, vec!["a.rs".into(), "b.rs".into()]);
  files.insert(1, vec!["b.rs".into(), "a.rs".into(), "c.rs".into()]);
  files.insert(2, vec!["d.rs".into()]);
  files.insert(4, vec!["c.rs".into()]);
  assert_eq!(overlaps(&files), vec![(1, 3, vec!["a.rs".into(), "b.rs".into()]), (1, 4, vec!["c.rs".into()])]);

  let mut c1 = pr(1);
  c1.current = false;
  let mut c2 = pr(2);
  c2.bug = true;
  c2.checks = CheckRollup::Failure;
  let forward = decide(&[c1.clone(), c2.clone(), pr(3)], &[], Stage::Parallel);
  let reversed = decide(&[pr(3), c2, c1], &[], Stage::Parallel);
  assert_eq!(forward, reversed);
}

#[test]
fn required_names_union_and_fail_closed() {
  let classic_key = format!("{REPO}/branches/main");
  let rules_key = format!("{REPO}/rules/branches/main");

  let mut fake = FakeGh::new(vec![
    (&classic_key, RouteVal::Json(json!(["CI Gate", "Lean Gate"]))),
    (&rules_key, RouteVal::Json(json!([[]]))),
  ]);
  assert_eq!(required_names(&mut fake, REPO).unwrap(), required_set());

  let mut fake = FakeGh::new(vec![
    (&classic_key, RouteVal::Json(json!([]))),
    (&rules_key, RouteVal::Json(json!([[status_rule(&["CI Gate", "Lean Gate"])]]))),
  ]);
  assert_eq!(required_names(&mut fake, REPO).unwrap(), required_set());
  let rules_call = fake.calls.iter().find(|c| c.join(" ").contains(&rules_key)).unwrap();
  assert!(rules_call.contains(&"--paginate".to_owned()));
  assert!(rules_call.contains(&"--slurp".to_owned()));

  let pages = json!([
    [{ "type": "merge_queue", "parameters": {} }, status_rule(&["CI Gate", "Lean Gate"])],
    [{ "type": "pull_request", "parameters": {} }, status_rule(&["Quint Gate", "CI Gate"])]
  ]);
  let mut fake =
    FakeGh::new(vec![(&classic_key, RouteVal::Json(json!(["CI Gate"]))), (&rules_key, RouteVal::Json(pages))]);
  let expected: BTreeSet<String> = ["CI Gate", "Lean Gate", "Quint Gate"].into_iter().map(str::to_owned).collect();
  assert_eq!(required_names(&mut fake, REPO).unwrap(), expected);

  for (classic, rules) in [
    (json!([]), json!([[]])),
    (json!([]), json!([[{ "type": "merge_queue", "parameters": {} }], []])),
    (json!([]), json!([[status_rule(&[])]])),
    (Value::Null, json!([[status_rule(&["Quint Gate"])]])),
    (json!({ "message": "Not Found" }), json!([[status_rule(&["Quint Gate"])]])),
    (json!(["CI Gate", 7]), json!([[status_rule(&["Quint Gate"])]])),
    (json!(["CI Gate"]), json!({ "message": "Not Found" })),
    (json!(["CI Gate"]), json!([{ "type": "required_status_checks" }])),
    (json!(["CI Gate"]), json!([["required_status_checks"]])),
    (json!(["CI Gate"]), json!([[{ "type": "required_status_checks" }]])),
    (
      json!(["CI Gate"]),
      json!([[{ "type": "required_status_checks", "parameters": { "required_status_checks": "x" } }]]),
    ),
    (json!(["CI Gate"]), json!([[status_rule(&[""])]])),
    (
      json!(["CI Gate"]),
      json!([[{ "type": "required_status_checks", "parameters": { "required_status_checks": [{}] } }]]),
    ),
  ] {
    let mut bad = FakeGh::new(vec![(&classic_key, RouteVal::Json(classic)), (&rules_key, RouteVal::Json(rules))]);
    assert!(required_names(&mut bad, REPO).is_err());
  }

  let mut err_classic = FakeGh::new(vec![
    (&classic_key, RouteVal::Err("HTTP 403".into())),
    (&rules_key, RouteVal::Json(json!([[status_rule(&["Quint Gate"])]]))),
  ]);
  assert!(required_names(&mut err_classic, REPO).is_err());
}

#[test]
fn required_checks_reruns_ready_since_and_codeql_optionality() {
  let req = required_set();
  let mut checks = both_gates(Some("SUCCESS"), "COMPLETED");
  checks.push(run_check(Some("FAILURE"), "COMPLETED", "Optional"));
  assert_eq!(required_checks(&checks, &req, "").unwrap(), CheckRollup::Success);

  let fail_pend = vec![run_check(Some("FAILURE"), "COMPLETED", "CI Gate"), run_check(None, "IN_PROGRESS", "Lean Gate")];
  assert_eq!(required_checks(&fail_pend, &req, "").unwrap(), CheckRollup::Failure);
  assert_eq!(
    required_checks(&[run_check(Some("SUCCESS"), "COMPLETED", "CI Gate")], &req, "").unwrap(),
    CheckRollup::Pending
  );
  assert_eq!(required_checks(&[], &req, "").unwrap(), CheckRollup::Pending);
  assert_eq!(required_checks(&both_gates(None, "QUEUED"), &req, "").unwrap(), CheckRollup::Pending);

  // Rerun ordering
  let old_fail = run_at(Some("FAILURE"), "COMPLETED", Some("2026-12-15T06:00:00Z"), None, 1);
  let new_ok = run_at(Some("SUCCESS"), "COMPLETED", Some("2026-12-15T07:00:00Z"), None, 2);
  let mut combined = vec![new_ok[0].clone()];
  combined.extend(old_fail.clone());
  assert_eq!(required_checks(&combined, &req, "").unwrap(), CheckRollup::Success);

  let old_ok = run_at(Some("SUCCESS"), "COMPLETED", Some("2026-12-15T06:00:00Z"), Some("2026-12-15T06:30:00Z"), 1);
  let queued_new = run_at(None, "QUEUED", None, None, 2);
  let mut c1 = vec![old_ok[0].clone()];
  c1.extend(queued_new.clone());
  assert_eq!(required_checks(&c1, &req, "").unwrap(), CheckRollup::Pending);

  // StatusContext newest decides
  let lean = run_check(Some("SUCCESS"), "COMPLETED", "Lean Gate");
  let old = "2026-12-15T06:00:00Z";
  let new = "2026-12-15T07:00:00Z";
  assert_eq!(
    required_checks(&[status_at("SUCCESS", new), status_at("FAILURE", old), lean.clone()], &req, "").unwrap(),
    CheckRollup::Success
  );
  assert_eq!(
    required_checks(&[status_at("SUCCESS", old), status_at("ERROR", new), lean.clone()], &req, "").unwrap(),
    CheckRollup::Failure
  );
  assert_eq!(
    required_checks(&[status_at("PENDING", new), status_at("FAILURE", old), lean], &req, "").unwrap(),
    CheckRollup::Pending
  );

  // Draft-time checks before READY do not count (#646)
  assert_eq!(required_checks(&old_ok, &req, READY).unwrap(), CheckRollup::Pending);
  let mut late_ci = run_check(Some("SUCCESS"), "COMPLETED", "CI Gate");
  late_ci["startedAt"] = json!("2026-12-15T07:05:00Z");
  late_ci["databaseId"] = json!(1);
  late_ci["checkSuite"] = json!({ "createdAt": "2026-12-15T06:50:00Z" });
  let mut late_lean = run_check(Some("SUCCESS"), "COMPLETED", "Lean Gate");
  late_lean["startedAt"] = json!("2026-12-15T07:06:00Z");
  late_lean["databaseId"] = json!(2);
  late_lean["checkSuite"] = json!({ "createdAt": "2026-12-15T06:50:00Z" });
  assert_eq!(required_checks(&[late_ci, late_lean], &req, READY).unwrap(), CheckRollup::Pending);

  // CodeQL missing or neutral does not block green required gates (ported from workflow_triggers_test.py)
  let main_req: BTreeSet<String> =
    ["Fraktor CI Gate", "Lean Verify Gate", "PR readiness"].into_iter().map(str::to_owned).collect();
  let green: Vec<Value> = main_req.iter().map(|name| run_check(Some("SUCCESS"), "COMPLETED", name)).collect();
  assert_eq!(required_checks(&green, &main_req, "").unwrap(), CheckRollup::Success);
  let mut with_neutral = green.clone();
  with_neutral.push(run_check(Some("NEUTRAL"), "COMPLETED", "CodeQL"));
  assert_eq!(required_checks(&with_neutral, &main_req, "").unwrap(), CheckRollup::Success);
  let mut missing_one = green[1..].to_vec();
  missing_one.push(run_check(Some("NEUTRAL"), "COMPLETED", "CodeQL"));
  assert_ne!(required_checks(&missing_one, &main_req, "").unwrap(), CheckRollup::Success);
}

#[test]
fn head_review_grace_cap_bugbot_and_force_push() {
  let eval_head = |at: &str, reviews: &[(&str, &str)], extra_checks: Vec<Value>, ready: &[&str], threads: &[bool]| {
    let mut all = both_gates(Some("SUCCESS"), "COMPLETED");
    all.extend(extra_checks);
    let mut node = pr_node(1, all, &[], threads, false, false, None);
    node["createdAt"] = json!("2026-12-15T11:16:57Z");
    node["ready"]["nodes"] = json!(ready.iter().map(|t| json!({ "createdAt": t })).collect::<Vec<_>>());
    node["reviews"]["nodes"] = json!(reviews
      .iter()
      .map(|(login, oid)| json!({ "author": { "login": login }, "commit": { "oid": oid }, "submittedAt": "2026-12-15T16:02:00Z" }))
      .collect::<Vec<_>>());
    let commit = &mut node["commits"]["nodes"][0]["commit"];
    commit["committedDate"] = json!("2026-12-15T11:07:27Z");
    let suite = if ready.is_empty() { "2026-12-15T16:00:00Z" } else { "2026-12-15T11:16:56Z" };
    if !ready.is_empty() {
      commit["statusCheckRollup"]["contexts"]["nodes"].as_array_mut().unwrap().push(run_check(
        Some("SUCCESS"),
        "COMPLETED",
        "Draft checks",
      ));
      let tc = commit["statusCheckRollup"]["contexts"]["totalCount"].as_u64().unwrap();
      commit["statusCheckRollup"]["contexts"]["totalCount"] = json!(tc + 1);
      commit["statusCheckRollup"]["contexts"]["nodes"].as_array_mut().unwrap().last_mut().unwrap()["checkSuite"] =
        json!({ "createdAt": suite });
    } else {
      commit["statusCheckRollup"]["contexts"]["nodes"][0]["checkSuite"] = json!({ "createdAt": suite });
    }
    let now = parse_rfc3339_secs(&format!("2026-12-15T{at}+00:00")).unwrap();
    let pull = to_pull(&node, &required_set(), now, complete_evidence()).unwrap();
    decide(&[pull], &[], Stage::Parallel)
  };

  let r = eval_head("16:04:59", &[], vec![], &[], &[]);
  assert!(r.actions.is_empty());
  assert!(r.waits[0].contains("waiting for CodeRabbit on this head (since 2026-12-15T16:00:00Z)"));
  assert!(eval_head("16:14:59", &[], vec![], &[], &[]).actions.is_empty());
  assert!(!eval_head("16:15:00", &[], vec![], &[], &[]).actions.is_empty());

  let h1 = head_sha(1);
  assert!(eval_head("16:04:59", &[("coderabbitai", "old"), ("other", &h1)], vec![], &[], &[]).actions.is_empty());
  assert_eq!(eval_head("16:04:59", &[("coderabbitai", &h1)], vec![], &[], &[]).actions.len(), 1);
  assert!(eval_head("16:04:59", &[("coderabbitai", &h1)], vec![], &[], &[false]).actions.is_empty());

  let bot_check = |name: &str, status: &str, concl: Option<&str>| {
    let app = if name == "Cursor Bugbot" { "cursor" } else { "coderabbitai" };
    let mut c = run_check(concl, status, name);
    c["checkSuite"] = json!({ "app": { "slug": app }, "createdAt": "2026-12-15T16:00:00Z" });
    c
  };
  let both_running =
    vec![bot_check("CodeRabbit", "IN_PROGRESS", None), bot_check("Cursor Bugbot", "IN_PROGRESS", None)];
  assert!(eval_head("16:59:59", &[], both_running.clone(), &[], &[]).actions.is_empty());
  let cap_res = eval_head("17:00:00", &[], both_running, &[], &[]);
  assert_eq!(cap_res.actions[0].kind, ActionKind::Arm);
  let report = summary(Mode::Shadow, Stage::Parallel, "", &[pr(1)], &cap_res, &[]);
  assert!(report.contains("60-minute") && report.contains("CodeRabbit") && report.contains("Cursor Bugbot"));

  let done_bb = bot_check("Cursor Bugbot", "COMPLETED", Some("FAILURE"));
  assert!(!eval_head("16:04:59", &[("coderabbitai", &h1)], vec![done_bb], &[], &[]).actions.is_empty());

  // Force push restarts timers
  let mut node = pr_node(1, both_gates(Some("SUCCESS"), "COMPLETED"), &[], &[], false, false, None);
  node["lastForcePush"]["nodes"] = json!([{ "createdAt": "2026-12-15T18:00:00Z" }]);
  let now = parse_rfc3339_secs("2026-12-15T18:02:00+00:00").unwrap();
  let fp_res = decide(&[to_pull(&node, &required_set(), now, complete_evidence()).unwrap()], &[], Stage::Parallel);
  assert!(fp_res.actions.is_empty());
  assert!(fp_res.waits[0].contains("18:00:00Z"));
}

/// The check run that CodeRabbit leaves on a head when its trial limit is reached (#3108).
fn trial_limited_check(status: &str, conclusion: Option<&str>) -> Value {
  let mut check = run_check(conclusion, status, "CodeRabbit");
  check["databaseId"] = json!(12);
  check["title"] = json!("Usage pricing unavailable during trial");
  check["summary"] = json!(
    "Result: Rate limited - Usage pricing unavailable during trial\n\n| Step | Status | Time |\n| --- | --- | --- |\n\
     | Prepare review scope | Skipped | 4s 908ms |\n| Generate review feedback | Skipped | 0s |"
  );
  check["checkSuite"] = json!({ "app": { "slug": "coderabbitai" }, "createdAt": "2026-12-15T16:00:00Z" });
  check
}

#[test]
fn coderabbit_neutral_trial_limit_is_success_and_real_failures_still_block() {
  let state = |check: Value| coderabbit_state(&json!({ "headRefOid": head_sha(1) }), &[check]).unwrap();

  assert_eq!(state(trial_limited_check("COMPLETED", Some("NEUTRAL"))), ReviewStatus::Success);
  for conclusion in ["FAILURE", "ACTION_REQUIRED", "TIMED_OUT", "CANCELLED", "STALE", "STARTUP_FAILURE"] {
    let check = trial_limited_check("COMPLETED", Some(conclusion));
    assert_eq!(state(check), ReviewStatus::Failure, "{conclusion} must not pass on the text of its summary");
  }
  for status in ["QUEUED", "IN_PROGRESS"] {
    assert_eq!(state(trial_limited_check(status, None)), ReviewStatus::Pending, "{status}");
  }
}

#[test]
fn coderabbit_neutral_trial_limit_arms_without_waiting_for_the_review_cap() {
  let now = parse_rfc3339_secs("2026-12-15T16:01:00Z").unwrap();
  let decide_with = |conclusion: &str| {
    let mut fake = bot_line(vec![trial_limited_check("COMPLETED", Some(conclusion))]);
    let line = read_line(&mut fake, REPO, Stage::Parallel, now).unwrap();
    decide(&line.pulls, &[], Stage::Parallel)
  };

  let waits_for_review = |waits: &[String]| waits.iter().any(|w| w.starts_with("#1 skipped: waiting for CodeRabbit"));

  let neutral = decide_with("NEUTRAL");
  assert!(!waits_for_review(&neutral.waits), "{:?}", neutral.waits);
  assert_eq!(neutral.actions.iter().map(|a| a.kind).collect::<Vec<_>>(), [ActionKind::Arm]);

  let failure = decide_with("FAILURE");
  assert!(failure.actions.is_empty());
  assert!(waits_for_review(&failure.waits), "{:?}", failure.waits);
}

#[test]
fn read_line_pagination_108_contexts_self_status_and_review_confirmation() {
  let now = parse_rfc3339_secs("2026-12-15T16:30:00Z").unwrap();

  // 100+8 contexts
  let mut fake = paged_checks_fake();
  let line = read_line(&mut fake, REPO, Stage::Parallel, now).unwrap();
  assert_eq!(decide(&line.pulls, &[], Stage::Parallel).actions[0].kind, ActionKind::Arm);

  // Rerun in progress on page 2 stops arming
  let mut fake2 = paged_checks_fake();
  let page2 = fake2.route_json_mut("cursor=next-checks");
  let first_on_page2 = &mut page2["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
    ["statusCheckRollup"]["contexts"]["nodes"][0];
  first_on_page2["name"] = json!("CI Gate");
  first_on_page2["status"] = json!("IN_PROGRESS");
  first_on_page2["conclusion"] = Value::Null;
  first_on_page2["databaseId"] = json!(15);
  let line2 = read_line(&mut fake2, REPO, Stage::Parallel, now).unwrap();
  assert!(decide(&line2.pulls, &[], Stage::Parallel).actions.is_empty());

  // Self-wait prevention (#744): PR readiness status crosses 100 -> 101 boundary
  let mut first_checks = both_gates(Some("SUCCESS"), "COMPLETED");
  first_checks.extend(vec![run_check(Some("SUCCESS"), "COMPLETED", "Optional"); 98]);
  let mut first = pr_node(1, first_checks, &[], &[false, false], false, false, Some(101));
  first["mergeable"] = json!("CONFLICTING");
  first["mergeStateStatus"] = json!("DIRTY");
  first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["pageInfo"] =
    json!({ "hasNextPage": true, "endCursor": "more-checks" });
  let mut overall = status_at("FAILURE", "2026-12-15T16:00:00Z");
  overall["context"] = json!("PR readiness");
  overall["id"] = json!("overall");
  let last = pr_node(1, vec![overall], &[], &[], false, false, Some(101));
  let mut fake_self = base_fake(Some(first), false);
  fake_self.prepend("cursor=more-checks", RouteVal::Json(json!({ "data": { "repository": { "pullRequest": last } } })));
  fake_self.set("issues/1/comments", RouteVal::Raw(String::new()));
  let blocked = read_line(&mut fake_self, REPO, Stage::Parallel, now).unwrap();
  assert_eq!(blocked.pulls[0].checks, CheckRollup::Success);
  assert_eq!(blocked.pulls[0].unresolved, 2);
  assert_eq!(blocked.pulls[0].mergeable, MergeableState::Conflicting);
  assert!(!decide(&blocked.pulls, &[], Stage::Parallel).actions.iter().any(|a| a.kind == ActionKind::Arm));

  // Two-page thread confirmation catches reopen on page 1 + resolve on page 2
  struct SwitchingRunner {
    inner: FakeGh,
    switched: bool,
  }
  impl Runner for SwitchingRunner {
    fn run(&mut self, args: &[String]) -> Result<String, String> {
      if args.iter().any(|a| a == "cursor=more-threads") && !self.switched {
        self.switched = true;
        self.inner.route_json_mut("p1:pullRequest")["data"]["repository"]["p1"]["reviewThreads"]["nodes"][0]
          ["isResolved"] = json!(false);
        self.inner.route_json_mut("pullRequest(number:1){number headRefOid reviewThreads")["data"]["repository"]
          ["pullRequest"]["reviewThreads"]["nodes"][0]["isResolved"] = json!(false);
        self.inner.route_json_mut("cursor=more-threads")["data"]["repository"]["pullRequest"]["reviewThreads"]
          ["nodes"][0]["isResolved"] = json!(true);
      }
      self.inner.run(args)
    }
  }
  let mut sw = SwitchingRunner { inner: paged_threads_fake(), switched: false };
  let changed = read_line(&mut sw, REPO, Stage::Parallel, now).unwrap();
  assert!(changed.pulls.iter().all(|p| p.number != 1), "a PR whose threads changed must not reach the decision");
  assert!(changed.unread[&1].contains("review threads changed during pagination"), "{:?}", changed.unread);
  let blocked_after = read_line(&mut sw.inner, REPO, Stage::Parallel, now).unwrap();
  assert_eq!(blocked_after.pulls[0].unresolved, 1);
  assert!(decide(&blocked_after.pulls, &[], Stage::Parallel).actions.is_empty());

  // Restricted app selection via REST check-runs works without GraphQL app{}
  let mut cr = run_check(Some("SUCCESS"), "COMPLETED", "CodeRabbit");
  cr["databaseId"] = json!(12);
  let mut fake_bot = bot_line(vec![cr]);
  let line_bot = read_line(&mut fake_bot, REPO, Stage::Parallel, now).unwrap();
  assert_eq!(decide(&line_bot.pulls, &[], Stage::Parallel).actions[0].kind, ActionKind::Arm);
  assert!(fake_bot.calls.iter().any(|c| c.get(1).map(String::as_str) == Some("repos/o/r/check-runs/12")));
}

#[test]
fn fail_closed_on_partial_graphql_stale_pages_and_missing_identities() {
  // Partial GraphQL errors block apply before head revalidation
  let mut fake = base_fake(None, false);
  fake.route_json_mut("p1:pullRequest")["errors"] = json!([{ "message": "organization IP allow list" }]);
  assert_act_fails_without_writes(&mut fake, "incomplete GraphQL response");

  // Incomplete check page count / missing nodes / missing pageInfo
  type PageMutator = fn(&mut Value);
  let cases: [(PageMutator, &str); 4] = [
    (
      |end: &mut Value| {
        end["totalCount"] = json!(109);
      },
      "inconsistent page",
    ),
    (
      |end: &mut Value| {
        end["nodes"] = json!([]);
      },
      "inconsistent page",
    ),
    (
      |end: &mut Value| {
        end["pageInfo"] = Value::Null;
      },
      "inconsistent page",
    ),
    (
      |end: &mut Value| {
        end["pageInfo"] = json!({ "hasNextPage": true, "endCursor": "extra" });
      },
      "expected 108, read 108",
    ),
  ];
  for (mutate, expected_err) in cases {
    let mut f = paged_checks_fake();
    mutate(
      &mut f.route_json_mut("cursor=next-checks")["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
        ["statusCheckRollup"]["contexts"],
    );
    assert_act_fails_without_writes(&mut f, expected_err);
  }

  // Head changed on next page
  let mut stale = paged_checks_fake();
  stale.route_json_mut("cursor=next-checks")["data"]["repository"]["pullRequest"]["headRefOid"] = json!(head_sha(2));
  assert_act_fails_without_writes(&mut stale, "head changed while reading pages");

  // Duplicate check node ID
  let mut dup = paged_checks_fake();
  dup.route_json_mut("cursor=next-checks")["data"]["repository"]["pullRequest"]["commits"]["nodes"][0]["commit"]
    ["statusCheckRollup"]["contexts"]["nodes"][0]["id"] = json!("check-0");
  assert_act_fails_without_writes(&mut dup, "missing or repeated identity");

  // Missing check-run identity or mismatched head_sha
  let mut bb = run_check(Some("SUCCESS"), "COMPLETED", "Cursor Bugbot");
  bb["databaseId"] = json!(12);
  let mut bad_app = bot_line(vec![bb]);
  bad_app.route_json_mut("repos/o/r/check-runs/12")["head_sha"] = json!(head_sha(2));
  assert_act_fails_without_writes(&mut bad_app, "cannot verify review check run 12");
}

type NodeMutator = fn(&mut Value);

/// An incomplete answer for PR #2 of `base_fake`, whose PR #1 is green.
fn unread_second_pull(mutate: NodeMutator) -> FakeGh {
  let mut fake = base_fake(None, false);
  mutate(&mut fake.route_json_mut("p1:pullRequest")["data"]["repository"]["p2"]);
  fake.set("pulls/1/files", RouteVal::Raw(String::new()));
  fake.set("pulls/1", RouteVal::Raw(head_sha(1)));
  fake
}

fn options(stage: &str) -> CliOptions {
  let args = ["--repo", REPO, "--mode", "act", "--stage", stage, "--now", "2026-12-15T16:30:00Z"];
  parse_args(&args.map(str::to_owned)).unwrap()
}

#[test]
fn an_unread_pull_is_left_out_and_the_others_still_move() {
  let cases: [(NodeMutator, &str); 6] = [
    (|p2| p2["commits"]["nodes"][0]["commit"]["statusCheckRollup"] = Value::Null, "incomplete connection"),
    (
      |p2| p2["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["totalCount"] = json!(3),
      "check contexts expected 3, read 2",
    ),
    (|p2| p2["headRefOid"] = json!(head_sha(7)), "head changed while reading pages"),
    (|p2| p2["queueRemovals"] = Value::Null, "incomplete merge queue history"),
    (|p2| p2["commits"]["nodes"][0]["commit"]["checkSuites"] = json!({}), "incomplete check suites"),
    (|p2| p2["labels"] = Value::Null, "incomplete labels"),
  ];
  for (mutate, reason) in cases {
    let mut fake = unread_second_pull(mutate);
    let report = run_with_runner(&options("2"), &mut fake).unwrap_or_else(|err| panic!("{reason}: {err}"));
    assert_eq!(report.unread.len(), 1, "{reason}: {:?}", report.unread);
    assert!(report.unread[0].starts_with("#2 left out") && report.unread[0].contains(reason), "{:?}", report.unread);
    assert!(report.text.contains(&report.unread[0]), "the summary must name the unread PR: {}", report.text);
    assert_eq!(report.json["order"], json!([1]));
    let writes: Vec<String> = fake
      .calls
      .iter()
      .map(|call| call.join(" "))
      .filter(|call| ["mutation(", "-X POST", "-X PUT", "-X DELETE"].iter().any(|write| call.contains(write)))
      .collect();
    assert_eq!(writes.len(), 1, "{reason}: only PR #1 may be written to: {writes:?}");
    assert!(writes[0].contains("id=PR_1"), "{reason}: {writes:?}");

    let mut serial = unread_second_pull(mutate);
    let err = run_with_runner(&options("1"), &mut serial).err().expect("stage 1 stops, the order is unknown");
    assert!(err.contains(reason), "expected `{reason}`, got `{err}`");
    assert!(!serial.calls.iter().any(|call| call.join(" ").contains("mutation(")), "stage 1 must not write");
  }
}

#[test]
fn an_unread_pull_in_the_queue_still_counts_as_queued() {
  let mut fake = unread_second_pull(|p2| p2["queueRemovals"] = Value::Null);
  fake.route_json_mut("pullRequests(states:OPEN")["data"]["repository"]["pullRequests"]["nodes"][1]
    ["isInMergeQueue"] = json!(true);
  let now = parse_rfc3339_secs("2026-12-15T16:30:00Z").unwrap();
  let line = read_line(&mut fake, REPO, Stage::Parallel, now).unwrap();
  assert_eq!(line.queued_outside, [2]);
  assert_eq!(line.unread.keys().copied().collect::<Vec<_>>(), [2]);
}

#[test]
fn preserves_unread_diagnostics_when_apply_or_armed_files_fails() {
  // PR #2 is unread and PR #1 fails head revalidation during `apply`: both diagnostics and the
  // report must be preserved, and neither PR may be mutated.
  let mut apply_fail = unread_second_pull(|p2| p2["queueRemovals"] = Value::Null);
  apply_fail.set("pulls/1", RouteVal::Raw(head_sha(99)));
  let report = run_with_runner(&options("2"), &mut apply_fail).expect("report must still be built on apply failure");
  assert_eq!(report.unread.len(), 1, "{:?}", report.unread);
  assert!(
    report.unread[0].starts_with("#2 left out") && report.unread[0].contains("incomplete merge queue history"),
    "{:?}",
    report.unread
  );
  assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
  assert!(
    report.errors[0].contains("arm #1") && report.errors[0].contains("head changed before write"),
    "{:?}",
    report.errors
  );
  let combined = report.all_errors().join("; ");
  assert!(combined.contains(&report.unread[0]) && combined.contains(&report.errors[0]), "{combined}");
  assert!(report.text.contains(&report.unread[0]), "summary must keep unread note: {}", report.text);
  assert!(
    report.json["waits"].as_array().unwrap().iter().any(|w| w.as_str() == Some(report.unread[0].as_str())),
    "JSON waits must keep unread note: {}",
    report.json
  );
  assert!(
    !apply_fail.calls.iter().any(|call| call.join(" ").contains("mutation(")),
    "neither PR may be mutated when #1 fails revalidation and #2 is unread: {:?}",
    apply_fail.calls
  );

  // PR #2 is unread and `armed_files` fails after PR #1 is armed: both diagnostics and the report
  // must be preserved, and only PR #1 may be mutated.
  let mut files_fail = unread_second_pull(|p2| p2["queueRemovals"] = Value::Null);
  files_fail.set("pulls/1/files", RouteVal::Err("HTTP 500 Internal Server Error".into()));
  let report =
    run_with_runner(&options("2"), &mut files_fail).expect("report must still be built on armed_files failure");
  assert_eq!(report.unread.len(), 1, "{:?}", report.unread);
  assert!(
    report.unread[0].starts_with("#2 left out") && report.unread[0].contains("incomplete merge queue history"),
    "{:?}",
    report.unread
  );
  assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
  assert!(report.errors[0].contains("HTTP 500 Internal Server Error"), "{:?}", report.errors);
  let combined = report.all_errors().join("; ");
  assert!(combined.contains(&report.unread[0]) && combined.contains(&report.errors[0]), "{combined}");
  assert!(report.text.contains(&report.unread[0]), "summary must keep unread note: {}", report.text);
  assert!(
    report.json["waits"].as_array().unwrap().iter().any(|w| w.as_str() == Some(report.unread[0].as_str())),
    "JSON waits must keep unread note: {}",
    report.json
  );
  let writes: Vec<String> = files_fail
    .calls
    .iter()
    .map(|call| call.join(" "))
    .filter(|call| ["mutation(", "-X POST", "-X PUT", "-X DELETE"].iter().any(|write| call.contains(write)))
    .collect();
  assert_eq!(writes.len(), 1, "only PR #1 may be mutated: {writes:?}");
  assert!(writes[0].contains("id=PR_1"), "{writes:?}");
}

#[test]
fn rejects_unreadable_labels_and_unknown_queue_membership() {
  let now = parse_rfc3339_secs("2026-12-15T16:30:00Z").unwrap();

  // Empty label list with totalCount == 0 remains valid
  let empty_labels = pr_node(1, both_gates(Some("SUCCESS"), "COMPLETED"), &[], &[], false, false, None);
  let parsed = to_pull(&empty_labels, &required_set(), now, complete_evidence()).unwrap();
  assert!(!parsed.hold && !parsed.bug && !parsed.in_queue);

  // Unreadable label nodes (missing, null, non-string, or empty name) fail closed
  for bad_node in [json!({}), json!({ "name": Value::Null }), json!({ "name": 7 }), json!({ "name": "" }), Value::Null]
  {
    let mut node = pr_node(1, both_gates(Some("SUCCESS"), "COMPLETED"), &[], &[], false, false, None);
    node["labels"] = json!({ "totalCount": 1, "nodes": [bad_node.clone()] });
    let err = to_pull(&node, &required_set(), now, complete_evidence()).unwrap_err();
    assert!(err.contains("unreadable label"), "{err}");

    let mut fake = base_fake(Some(node), false);
    assert_act_fails_without_writes(&mut fake, "unreadable label");
  }

  // Missing or null isInMergeQueue on listed draft/fork PRs fails closed (including Serial mode)
  for bad_field in [None, Some(Value::Null), Some(json!("false"))] {
    let mut fake = base_fake(None, false);
    let fork_node = &mut fake.route_json_mut("cursor=c1")["data"]["repository"]["pullRequests"]["nodes"][1];
    match bad_field {
      | None => {
        fork_node.as_object_mut().unwrap().remove("isInMergeQueue");
      },
      | Some(v) => {
        fork_node["isInMergeQueue"] = v;
      },
    }
    let serial_opts = parse_args(&[
      "--repo".into(),
      REPO.into(),
      "--mode".into(),
      "act".into(),
      "--stage".into(),
      "1".into(),
      "--now".into(),
      "2026-12-15T16:30:00Z".into(),
    ])
    .unwrap();
    let err = run_with_runner(&serial_opts, &mut fake).err().expect("unknown queue membership stops the pass");
    assert!(err.contains("unknown merge queue membership"), "{err}");
    assert!(
      !fake.calls.iter().any(|c| c.iter().any(|a| a.starts_with(&format!("repos/{REPO}/pulls/")))),
      "head revalidation must not run on unknown queue membership"
    );
  }

  // Missing or null isInMergeQueue on PR detail node fails closed
  for bad_detail in [None, Some(Value::Null), Some(json!(0))] {
    let mut node = pr_node(1, both_gates(Some("SUCCESS"), "COMPLETED"), &[], &[], false, false, None);
    match bad_detail {
      | None => {
        node.as_object_mut().unwrap().remove("isInMergeQueue");
      },
      | Some(v) => {
        node["isInMergeQueue"] = v;
      },
    }
    let err = to_pull(&node, &required_set(), now, complete_evidence()).unwrap_err();
    assert!(err.contains("unknown merge queue membership"), "{err}");
  }

  // Genuine false on all listed/detail PRs succeeds as empty queue
  let mut ok_fake = base_fake(None, false);
  let line = read_line(&mut ok_fake, REPO, Stage::Serial, now).unwrap();
  assert!(line.queued_outside.is_empty());
  assert!(line.pulls.iter().all(|p| !p.in_queue));
}

#[test]
fn ejection_holds_the_removed_head_and_releases_a_later_push() {
  const REMOVED_AT: &str = "2026-12-22T21:10:57Z";
  let failed = queue_history(false, &[removed(REMOVED_AT, "merge_conflict")]);
  let blocked = Some("the merge queue removed this head with a failure at 2026-12-22T21:10:57+00:00".to_owned());

  // #2300: committed at 21:05:53Z, removed at 21:10:57Z, pushed at 21:14:51Z.
  let mut new_head = commit_with_suites(&["2026-12-22T21:14:51Z"]);
  new_head["committedDate"] = json!("2026-12-22T21:05:53Z");
  assert_eq!(ejection(&failed, &new_head), Ok(None));

  let removed_head = commit_with_suites(&["2026-12-22T20:26:31Z"]);
  assert_eq!(ejection(&failed, &removed_head), Ok(blocked.clone()));
  let rerun = commit_with_suites(&["2026-12-22T22:00:00Z", "2026-12-22T20:26:31Z"]);
  assert_eq!(ejection(&failed, &rerun), Ok(blocked.clone()), "a new suite must not release the removed head");
  assert_eq!(ejection(&failed, &commit_with_suites(&[REMOVED_AT])), Ok(blocked.clone()));

  for unknown in [json!({}), json!({ "checkSuites": null }), commit_with_suites(&[])] {
    assert_eq!(ejection(&failed, &unknown), Ok(blocked.clone()), "{unknown}");
  }
  let mut cut_off = commit_with_suites(&["2026-12-22T21:14:51Z"]);
  cut_off["checkSuites"]["totalCount"] = json!(101);
  assert_eq!(ejection(&failed, &cut_off), Ok(blocked));
}

#[test]
fn ejection_reads_the_last_failure_and_a_truncated_history() {
  let head = commit_with_suites(&["2026-12-15T05:00:00Z"]);
  let history = queue_history(false, &[
    removed("2026-12-15T04:00:00Z", "failed_checks"),
    removed("2026-12-15T06:00:00Z", "failed_checks"),
    removed("2026-12-15T07:00:00Z", "manual"),
  ]);
  assert_eq!(
    ejection(&history, &head),
    Ok(Some("the merge queue removed this head with a failure at 2026-12-15T06:00:00+00:00".into()))
  );
  let harmless = [removed("2026-12-15T06:00:00Z", "merged"), removed("2026-12-15T06:30:00Z", "manual")];
  assert_eq!(ejection(&queue_history(false, &harmless), &head), Ok(None));

  let hidden = Ok(Some("the merge queue history is cut off and may hide a failure of this head".to_owned()));
  assert_eq!(ejection(&queue_history(true, &harmless), &head), hidden);
  assert_eq!(ejection(&queue_history(true, &[]), &head), hidden);
  let newer = commit_with_suites(&["2026-12-15T06:00:01Z"]);
  assert_eq!(ejection(&queue_history(true, &harmless), &newer), Ok(None));
  let failure_visible = queue_history(true, &[removed("2026-12-15T04:00:00Z", "failed_checks")]);
  assert_eq!(ejection(&failure_visible, &head), Ok(None));

  assert_eq!(ejection(&Value::Null, &head), Err("incomplete merge queue history".into()));
}

#[test]
fn conflict_comments_overlaps_and_head_revalidation() {
  let mut cf = FakeGh::new(vec![("issues/1/comments", RouteVal::Raw("987\n".into()))]);
  assert!(conflict_noted(&mut cf, REPO, 1, &"c".repeat(40)).unwrap());
  assert!(cf.calls[0].contains(&"--paginate".to_owned()));
  assert!(conflict_comment(&"a".repeat(40)).contains(&format!("<!-- merge-line:conflict {} -->", "a".repeat(40))));

  let mut file_gh = FakeGh::new(vec![
    ("pulls/1/files", RouteVal::Raw("src/a b.rs\n".into())),
    ("pulls/2/files", RouteVal::Raw("src/a c.rs\n".into())),
  ]);
  let d = decide(&[pr(1), pr(2)], &[], Stage::Parallel);
  let files = armed_files(&mut file_gh, REPO, &[], &d).unwrap();
  assert_eq!(files.get(&1).unwrap(), &vec!["src/a b.rs".to_owned()]);
  assert!(overlaps(&files).is_empty());

  // Apply revalidates head before writing: stale PR #1 is refused without mutating, PR #2 still runs!
  let mut apply_gh = FakeGh::new(vec![
    ("repos/o/r/pulls/1", RouteVal::Raw(format!("{}\n", "f".repeat(40)))),
    ("repos/o/r/pulls/2", RouteVal::Raw(format!("{}\n", head_sha(2)))),
  ]);
  let mut node_ids = BTreeMap::new();
  node_ids.insert(1, "PR_1".into());
  node_ids.insert(2, "PR_2".into());
  let line = Line { pulls: vec![pr(1), pr(2)], node_ids, queued_outside: vec![], unread: BTreeMap::new() };
  let actions = vec![
    Action { kind: ActionKind::Arm, pr: 1, head: head_sha(1), reason: String::new() },
    Action { kind: ActionKind::Arm, pr: 2, head: head_sha(2), reason: String::new() },
  ];
  let err = apply(&mut apply_gh, REPO, Mode::Act, Stage::Parallel, &line, &actions).unwrap_err();
  assert!(err.contains("arm #1") && err.contains("head changed before write"), "{err}");
  assert!(!apply_gh.calls.iter().any(|c| c.iter().any(|a| a.contains("id=PR_1"))), "PR_1 must not be mutated");
  assert!(apply_gh.calls.iter().any(|c| c.iter().any(|a| a.contains("id=PR_2"))), "PR_2 must still be mutated");
}

#[test]
fn retrying_uses_bounded_exponential_backoff_and_stops_on_non_transient() {
  struct Flaky {
    calls: u32,
    err: &'static str,
    succeed_on: u32,
  }
  impl Runner for Flaky {
    fn run(&mut self, _args: &[String]) -> Result<String, String> {
      self.calls += 1;
      if self.calls < self.succeed_on {
        Err(self.err.into())
      } else {
        Ok("ok".into())
      }
    }
  }

  let mut sleeps = Vec::new();
  let mut r = RetryingRunner::with_policy(
    Flaky { calls: 0, err: "gh api: HTTP 503 Service Unavailable", succeed_on: 4 },
    4,
    2_000,
    5_000,
    |d: Duration| sleeps.push(d.as_millis()),
  );
  assert_eq!(r.run(&["api".into()]).unwrap(), "ok");
  assert_eq!(sleeps, vec![2_000, 4_000, 5_000]);

  // Timeout errors retry
  let mut sleeps2 = Vec::new();
  let mut r2 = RetryingRunner::with_policy(
    Flaky { calls: 0, err: "gh api: timed out waiting for response", succeed_on: 2 },
    3,
    5_000,
    20_000,
    |d: Duration| sleeps2.push(d.as_millis()),
  );
  assert_eq!(r2.run(&["api".into()]).unwrap(), "ok");
  assert_eq!(sleeps2, vec![5_000]);

  // tries=0 stops finitely after 1 attempt
  let mut sleeps3 = Vec::new();
  let mut r3 = RetryingRunner::with_policy(
    Flaky { calls: 0, err: "gh api: HTTP 503 Service Unavailable", succeed_on: 99 },
    0,
    2_000,
    5_000,
    |d: Duration| sleeps3.push(d.as_millis()),
  );
  assert!(r3.run(&["api".into()]).is_err());
  assert!(sleeps3.is_empty());

  // Non-transient 422 fails immediately with zero retries
  let mut sleeps4 = Vec::new();
  let mut r4 = RetryingRunner::with_policy(
    Flaky { calls: 0, err: "gh api: HTTP 422 Unprocessable Entity", succeed_on: 99 },
    3,
    2_000,
    5_000,
    |d: Duration| sleeps4.push(d.as_millis()),
  );
  assert!(r4.run(&["api".into()]).is_err());
  assert!(sleeps4.is_empty());
}

#[test]
fn rfc3339_roundtrip_and_timezone_offsets() {
  let secs = parse_rfc3339_secs("2026-12-15T16:04:59Z").unwrap();
  assert_eq!(format_utc_rfc3339(secs), "2026-12-15T16:04:59+00:00");
  assert_eq!(parse_rfc3339_secs("2026-12-15T16:04:59+00:00").unwrap(), secs);
  assert_eq!(parse_rfc3339_secs("2026-12-16T01:04:59+09:00").unwrap(), secs);
  assert_eq!(parse_rfc3339_secs("2026-12-15T16:04:59.123456Z").unwrap(), secs);
  assert!(parse_rfc3339_secs("not-a-timestamp").is_err());
}

fn dilated(base: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|v| v.parse::<f64>().ok())
    .filter(|v| v.is_finite() && *v > 0.0)
    .map(|v| v.max(1.0))
    .unwrap_or(1.0);
  Duration::try_from_secs_f64(base.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

/// Longest time that one runner call may take.
fn max_elapsed() -> Duration {
  dilated(Duration::from_secs(5))
}

/// Deadline for a command that hangs, so the test does not wait longer than needed.
fn short_deadline() -> Duration {
  dilated(Duration::from_millis(80))
}

fn shell(deadline: Duration, script: &str, args: &[String]) -> Result<String, String> {
  let mut full = vec!["-c".into(), script.into(), "sh".into()];
  full.extend_from_slice(args);
  GhRunner::with_command("/bin/sh", deadline).run(&full)
}

/// Runs a script that gets the attempt number as `$1`. Attempt 1 hangs and gets the short deadline.
/// Later attempts have to succeed on a loaded machine, so they get the full limit.
struct FirstAttemptHangs {
  script:  String,
  attempt: u32,
}

impl Runner for FirstAttemptHangs {
  fn run(&mut self, _args: &[String]) -> Result<String, String> {
    self.attempt += 1;
    let deadline = if self.attempt == 1 { short_deadline() } else { max_elapsed() };
    shell(deadline, &self.script, &[self.attempt.to_string()])
  }
}

/// `hang` is what attempt 1 runs. Attempt 2 takes longer than the short deadline and then succeeds.
fn assert_recovers_after_timeout(hang: &str) {
  let slow_secs = short_deadline().as_secs_f64() * 2.0;
  let script = format!("if [ \"$1\" = 1 ]; then {hang}; fi; sleep {slow_secs}; printf 'recovered'");
  let mut sleeps = Vec::new();
  let mut retrying = RetryingRunner::with_policy(FirstAttemptHangs { script, attempt: 0 }, 2, 1, 1, |d: Duration| {
    sleeps.push(d.as_millis())
  });
  let start = Instant::now();
  assert_eq!(retrying.run(&[]), Ok("recovered".to_owned()));
  assert_eq!(sleeps, vec![1]);
  assert!(start.elapsed() < max_elapsed(), "retried command hung: {:?}", start.elapsed());
}

/// The shell has to exit before the deadline for the timeout to come from `stream`. When a loaded
/// machine needs longer than the deadline for that, the deadline is doubled.
fn assert_pipe_timeout(script: &str, stream: &str) {
  let mut deadline = short_deadline();
  loop {
    let start = Instant::now();
    let err = shell(deadline, script, &[]).unwrap_err();
    assert!(start.elapsed() < max_elapsed(), "descendant holding {stream} blocked runner: {:?}", start.elapsed());
    assert!(err.contains("timed out"), "expected {stream} timeout, got: {err}");
    if err.ends_with(&format!("collecting {stream}")) {
      return;
    }
    deadline *= 2;
    assert!(deadline < max_elapsed(), "expected {stream} timeout, got: {err}");
  }
}

#[test]
fn gh_runner_enforces_deadline_and_retrying_runner_retries_timeouts() {
  assert_eq!(GhRunner::new().timeout, Duration::from_secs(120));
  assert_eq!(shell(max_elapsed(), "printf 'ok'", &[]), Ok("ok".to_owned()));

  let hang = format!("exec sleep {}", max_elapsed().as_secs().saturating_add(30));
  assert_recovers_after_timeout(&hang);

  let mut exhaust_sleeps = Vec::new();
  let mut always_hangs =
    RetryingRunner::with_policy(GhRunner::with_command("/bin/sh", short_deadline()), 2, 1, 1, |d: Duration| {
      exhaust_sleeps.push(d.as_millis())
    });
  let start = Instant::now();
  let err = always_hangs.run(&["-c".into(), hang]).unwrap_err();
  assert!(err.contains("timed out"), "expected timeout error, got: {err}");
  assert_eq!(exhaust_sleeps, vec![1]);
  assert!(start.elapsed() < max_elapsed(), "hanging command exceeded timeout: {:?}", start.elapsed());
}

#[test]
fn gh_runner_enforces_deadline_when_descendant_holds_pipes_open() {
  let hang_secs = max_elapsed().as_secs().saturating_add(30);

  // The direct child exits while a background descendant keeps one of the pipes open.
  assert_pipe_timeout(&format!("sleep {hang_secs} & printf 'partial'"), "stdout");
  assert_pipe_timeout(&format!("sleep {hang_secs} >/dev/null & printf 'ok'"), "stderr");

  // RetryingRunner retries the timeout of a held pipe and succeeds on the next attempt.
  assert_recovers_after_timeout(&format!("sleep {hang_secs} & exit 0"));
}
