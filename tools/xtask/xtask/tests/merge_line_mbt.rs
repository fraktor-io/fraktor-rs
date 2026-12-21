// SPDX-License-Identifier: Apache-2.0
//! Real-path 1:1 CLI MBT replays of `merge_line.qnt`, `review_gate.qnt`, and `review_scan.qnt`
//! (#746). Every trace step invokes the real `xtask merge-line` binary against scripted GitHub
//! API responses via a compiled mock `gh` binary on `PATH`, with zero test-only hooks in `xtask`.
use std::{
  fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use merge_line_domain::{evaluate_review_gate, ReviewGateVerdict, ReviewStatus, REVIEW_CAP_SECS, REVIEW_GRACE_SECS};
use serde_json::{json, Value};
use tempfile::tempdir;

const REPO: &str = "o/r";
const WORKFLOWS_JSON: &str = include_str!("../../tests/workflows.json");

fn xtask_bin() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let workspace_manifest = if manifest.join("xtask/Cargo.toml").is_file() {
      manifest.join("Cargo.toml")
    } else {
      manifest.parent().unwrap().join("Cargo.toml")
    };
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "--manifest-path"])
      .arg(&workspace_manifest)
      .args(["-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .expect("built xtask CLI")
  })
}

fn mock_gh_bin() -> &'static Path {
  static BIN: OnceLock<PathBuf> = OnceLock::new();
  BIN.get_or_init(|| {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let src = if manifest.join("tests/support/merge_line_gh.rs").is_file() {
      manifest.join("tests/support/merge_line_gh.rs")
    } else {
      manifest.join("xtask/tests/support/merge_line_gh.rs")
    };
    let out = std::env::current_exe().unwrap().with_extension("merge-line-mock-gh");
    let status = Command::new("rustc").args(["--edition=2021"]).arg(&src).arg("-o").arg(&out).status().unwrap();
    assert!(status.success(), "failed to compile merge_line_gh.rs");
    out
  })
}

fn head_sha(n: u64) -> String {
  format!("{n:040}")
}

fn run_check(conclusion: Option<&str>, status: &str, name: &str) -> Value {
  json!({ "__typename": "CheckRun", "name": name, "status": status, "conclusion": conclusion })
}

fn both_gates() -> Vec<Value> {
  let mut ci = run_check(Some("SUCCESS"), "COMPLETED", "CI Gate");
  ci["databaseId"] = json!(1);
  let mut lean = run_check(Some("SUCCESS"), "COMPLETED", "Lean Gate");
  lean["databaseId"] = json!(2);
  vec![ci, lean]
}

fn pr_node(n: u64, checks: Vec<Value>, labels: &[&str], threads: &[bool], total_override: Option<usize>) -> Value {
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
  let label_nodes: Vec<Value> = labels.iter().map(|l| json!({ "name": l })).collect();
  let thread_nodes: Vec<Value> =
    threads.iter().enumerate().map(|(i, &res)| json!({ "id": format!("thread-{i}"), "isResolved": res })).collect();
  json!({
    "id": format!("PR_{n}"),
    "number": n,
    "headRefOid": head_sha(n),
    "createdAt": format!("2026-12-15T00:{n:02}:00Z"),
    "additions": 30,
    "deletions": 12,
    "mergeable": "MERGEABLE",
    "mergeStateStatus": "CLEAN",
    "isInMergeQueue": false,
    "autoMergeRequest": Value::Null,
    "labels": { "totalCount": label_nodes.len(), "nodes": label_nodes },
    "lastForcePush": { "nodes": [] },
    "reviews": { "nodes": [] },
    "reviewThreads": {
      "totalCount": thread_nodes.len(),
      "nodes": thread_nodes,
      "pageInfo": { "hasNextPage": false, "endCursor": Value::Null }
    },
    "timelineItems": { "nodes": [{ "__typename": "PullRequestCommit", "commit": { "oid": head_sha(n) } }] },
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

struct MockEnv {
  dir: tempfile::TempDir,
  routes: Vec<(String, String)>,
}

impl MockEnv {
  fn new() -> Self {
    let dir = tempdir().unwrap();
    symlink(mock_gh_bin(), dir.path().join("gh")).unwrap();
    Self { dir, routes: Vec::new() }
  }

  fn route_json(&mut self, name: &str, needle: &str, body: &Value) {
    self.route_raw(name, needle, &body.to_string());
  }

  fn route_raw(&mut self, name: &str, needle: &str, body: &str) {
    if !self.routes.iter().any(|(n, _)| n == name) {
      self.routes.push((name.to_owned(), needle.to_owned()));
    }
    fs::write(self.dir.path().join(format!("resp_{name}")), body).unwrap();
  }

  fn route_indexed_json(&mut self, name: &str, needle: &str, index: usize, body: &Value) {
    if !self.routes.iter().any(|(n, _)| n == name) {
      self.routes.push((name.to_owned(), needle.to_owned()));
    }
    fs::write(self.dir.path().join(format!("resp_{name}_{index}")), body.to_string()).unwrap();
  }

  fn run_cli(&self, now: &str) -> Result<Value, String> {
    let table = self.routes.iter().map(|(n, k)| format!("{n}\t{k}")).collect::<Vec<_>>().join("\n");
    fs::write(self.dir.path().join("routes.txt"), table).unwrap();
    let out = Command::new(xtask_bin())
      .args(["merge-line", "--repo", REPO, "--mode", "shadow", "--now", now, "--json"])
      .env("PATH", self.dir.path())
      .env("GH_MOCK_DIR", self.dir.path())
      .env_remove("GITHUB_STEP_SUMMARY")
      .output()
      .unwrap();
    if !out.status.success() {
      return Err(String::from_utf8_lossy(&out.stderr).trim().to_owned());
    }
    Ok(serde_json::from_slice(&out.stdout).expect("JSON report from xtask merge-line"))
  }
}

fn base_mock(first: Value) -> MockEnv {
  let mut env = MockEnv::new();
  let p2 = pr_node(
    2,
    vec![run_check(None, "IN_PROGRESS", "CI Gate"), run_check(None, "IN_PROGRESS", "Lean Gate")],
    &["merge-hold"],
    &[],
    None,
  );
  let mut p2_fixed = p2;
  p2_fixed["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"][0]["databaseId"] = json!(10);
  p2_fixed["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"][1]["databaseId"] = json!(11);
  env.route_json(
    "list",
    "pullRequests(states:OPEN",
    &json!({
      "data": {
        "repository": {
          "pullRequests": {
            "pageInfo": { "hasNextPage": false, "endCursor": Value::Null },
            "nodes": [
              { "number": 1, "headRefOid": head_sha(1), "isDraft": false, "isCrossRepository": false, "isInMergeQueue": false },
              { "number": 2, "headRefOid": head_sha(2), "isDraft": false, "isCrossRepository": false, "isInMergeQueue": false }
            ]
          }
        }
      }
    }),
  );
  env.route_json("details", "p1:pullRequest", &json!({ "data": { "repository": { "p1": first, "p2": p2_fixed } } }));
  env.route_json("rules", "rules/branches/main", &json!([[]]));
  env.route_json("classic", "repos/o/r/branches/main", &json!(["CI Gate", "Lean Gate"]));
  env.route_raw("files", "pulls/1/files", "");
  env.route_raw("comments", "issues/1/comments", "");
  env
}

fn paged_checks_mock() -> (MockEnv, Value, Value) {
  let mut first_checks = vec![run_check(Some("SUCCESS"), "COMPLETED", "Optional"); 99];
  first_checks.push(both_gates().remove(1));
  let mut first = pr_node(1, first_checks, &[], &[], Some(108));
  first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["pageInfo"] =
    json!({ "hasNextPage": true, "endCursor": "next-checks" });

  let mut last_checks = vec![run_check(Some("SUCCESS"), "COMPLETED", "Optional"); 7];
  last_checks.push(both_gates().remove(0));
  let mut last = pr_node(1, last_checks, &[], &[], Some(108));
  let end_nodes =
    last["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"].as_array_mut().unwrap();
  for (i, node) in end_nodes.iter_mut().enumerate() {
    node["id"] = json!(format!("check-{}", 100 + i));
  }
  let mut env = MockEnv::new();
  env.route_json("next_checks", "cursor=next-checks", &json!({ "data": { "repository": { "pullRequest": last } } }));
  (env, first, last)
}

/// Mutated controller behaviors tested against the unchanged Quint traces in `workflows.json`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum MergeLineMutant {
  None,
  /// Ignores the `merge-hold` label, matching a controller with a broken hold-label check.
  IgnoreHold,
  /// Accepts page 1 as complete instead of failing closed when page 2 omits check nodes.
  MissingChecks,
  /// Ignores a changed `headRefOid` on page 2 instead of rejecting the stale page.
  StalePage,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReviewGateMutant {
  None,
  /// Extends the CodeRabbit grace window by 1 second (901s instead of 900s).
  ExtendGrace,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReviewScanMutant {
  None,
  /// Reuses stale page-1 thread resolutions during confirmation instead of re-reading live state.
  StaleConfirmation,
}

fn observe_merge_line_step(action: &str, mutant: MergeLineMutant) -> (bool, bool) {
  let now = "2026-12-15T16:30:00Z";
  let env = match action {
    | "init" | "restricted" => {
      let mut e = base_mock(pr_node(1, both_gates(), &["bug"], &[true], None));
      e.route_json("classic", "branches/main", &json!([]));
      e
    },
    | "hundred" | "selfStatus" => {
      let mut checks = both_gates();
      checks.extend(vec![run_check(Some("SUCCESS"), "COMPLETED", "Optional"); 98]);
      let mut first = pr_node(1, checks, &[], &[], None);
      if action == "selfStatus" {
        first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["totalCount"] = json!(101);
        first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["pageInfo"] =
          json!({ "hasNextPage": true, "endCursor": "more-checks" });
      }
      let mut e = MockEnv::new();
      if action == "selfStatus" {
        let overall = json!({
          "__typename": "StatusContext",
          "id": "overall",
          "context": "PR readiness",
          "state": "FAILURE",
          "createdAt": "2026-12-15T16:00:00Z"
        });
        let last = pr_node(1, vec![overall], &[], &[], Some(101));
        e.route_json(
          "more_checks",
          "cursor=more-checks",
          &json!({ "data": { "repository": { "pullRequest": last } } }),
        );
      }
      let base = base_mock(first);
      for (name, needle) in base.routes {
        let body = fs::read_to_string(base.dir.path().join(format!("resp_{name}"))).unwrap();
        e.route_raw(&name, &needle, &body);
      }
      e
    },
    | "missingChecks" | "stalePage" | "resolved" | "retry" | "duplicate" | "hold" | "conflict" | "staleHead" => {
      let (mut e, mut first, mut last) = paged_checks_mock();
      match action {
        | "missingChecks" => {
          if mutant == MergeLineMutant::MissingChecks {
            first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["totalCount"] = json!(100);
            first["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["pageInfo"] =
              json!({ "hasNextPage": false, "endCursor": Value::Null });
          } else {
            last["commits"]["nodes"][0]["commit"]["statusCheckRollup"]["contexts"]["nodes"] = json!([]);
          }
        },
        | "stalePage" => {
          if mutant != MergeLineMutant::StalePage {
            last["headRefOid"] = json!(head_sha(2));
          }
        },
        | "duplicate" => {
          first["autoMergeRequest"] = json!({});
        },
        | "hold" => {
          let labels: &[&str] = if mutant == MergeLineMutant::IgnoreHold { &["wrong-label"] } else { &["merge-hold"] };
          first["labels"] = pr_node(1, vec![], labels, &[], None)["labels"].clone();
        },
        | "conflict" => {
          first["mergeable"] = json!("CONFLICTING");
          first["mergeStateStatus"] = json!("DIRTY");
        },
        | "staleHead" => {
          first["headRefOid"] = json!(head_sha(2));
        },
        | "resolved" | "retry" => {},
        | other => panic!("unexpected paged merge_line action: {other}"),
      }
      e.route_json("next_checks", "cursor=next-checks", &json!({ "data": { "repository": { "pullRequest": last } } }));
      let base = base_mock(first);
      for (name, needle) in base.routes {
        let body = fs::read_to_string(base.dir.path().join(format!("resp_{name}"))).unwrap();
        e.route_raw(&name, &needle, &body);
      }
      e
    },
    | "missingThreads" | "reopened" => {
      let mut first = pr_node(1, both_gates(), &[], &[true; 100], None);
      first["reviewThreads"]["totalCount"] = json!(101);
      first["reviewThreads"]["pageInfo"] = json!({ "hasNextPage": true, "endCursor": "more-threads" });
      let mut last = pr_node(1, vec![], &[], &[false], None);
      last["reviewThreads"]["totalCount"] = json!(101);
      last["reviewThreads"]["nodes"][0]["id"] = json!("thread-100");
      if action == "missingThreads" {
        last["reviewThreads"]["nodes"] = json!([]);
      }
      let mut e = MockEnv::new();
      e.route_json(
        "more_threads",
        "cursor=more-threads",
        &json!({ "data": { "repository": { "pullRequest": last } } }),
      );
      let base = base_mock(first);
      for (name, needle) in base.routes {
        let body = fs::read_to_string(base.dir.path().join(format!("resp_{name}"))).unwrap();
        e.route_raw(&name, &needle, &body);
      }
      e
    },
    | other => panic!("unknown merge_line action: {other}"),
  };

  match env.run_cli(now) {
    | Ok(report) => {
      let arms = report["actions"].as_array().unwrap().iter().any(|a| a["kind"] == "arm" && a["pr"] == 1);
      (true, arms)
    },
    | Err(err) => {
      assert!(
        err.contains("inconsistent page")
          || err.contains("head changed while reading pages")
          || err.contains("no required status checks"),
        "unexpected fail-closed error for {action}: {err}"
      );
      (false, false)
    },
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  action: String,
  field: String,
  expected: String,
  actual: String,
}

fn replay_merge_line(mutant: MergeLineMutant) -> Result<(), Divergence> {
  let traces: Value = serde_json::from_str(WORKFLOWS_JSON).unwrap();
  let inputs = traces["merge_line"]["inputs"].as_array().unwrap();
  let expected = traces["merge_line"]["expected"].as_array().unwrap();
  assert_eq!(inputs.len(), expected.len());
  for (step, (action_val, exp_val)) in inputs.iter().zip(expected.iter()).enumerate() {
    let action = action_val.as_str().unwrap();
    let (exp_complete, exp_arm) = (exp_val[0].as_bool().unwrap(), exp_val[1].as_bool().unwrap());
    let (actual_complete, actual_arm) = observe_merge_line_step(action, mutant);
    if exp_complete != actual_complete {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "complete".into(),
        expected: exp_complete.to_string(),
        actual: actual_complete.to_string(),
      });
    }
    if exp_arm != actual_arm {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "arm".into(),
        expected: exp_arm.to_string(),
        actual: actual_arm.to_string(),
      });
    }
  }
  Ok(())
}

fn evaluate_review_gate_with_extended_grace(elapsed_secs: u64, status: ReviewStatus) -> ReviewGateVerdict {
  let waiting = match status {
    | ReviewStatus::Pending | ReviewStatus::Failure => true,
    | ReviewStatus::Absent => elapsed_secs < REVIEW_GRACE_SECS + 1,
    | ReviewStatus::Success => false,
  };
  if !waiting {
    ReviewGateVerdict::Ready
  } else if elapsed_secs >= REVIEW_CAP_SECS {
    ReviewGateVerdict::Override { coderabbit: true, bugbot: false }
  } else {
    ReviewGateVerdict::Wait { coderabbit: true, bugbot: false }
  }
}

fn observe_review_gate_step(
  seconds: u64,
  started: bool,
  pending: bool,
  green: bool,
  mutant: ReviewGateMutant,
) -> (String, bool) {
  let status = if pending {
    ReviewStatus::Pending
  } else if started {
    ReviewStatus::Success
  } else {
    ReviewStatus::Absent
  };
  let domain_verdict = match mutant {
    | ReviewGateMutant::None => evaluate_review_gate(seconds, status, false),
    | ReviewGateMutant::ExtendGrace => evaluate_review_gate_with_extended_grace(seconds, status),
  };
  let domain_label = match domain_verdict {
    | ReviewGateVerdict::Ready => "ready",
    | ReviewGateVerdict::Wait { .. } => "wait",
    | ReviewGateVerdict::Override { .. } => "override",
  };

  let mut checks =
    if green { both_gates() } else { vec![run_check(None, "IN_PROGRESS", "CI Gate"), both_gates().remove(1)] };
  checks[0]["databaseId"] = json!(1);
  checks[0]["checkSuite"] = json!({ "createdAt": "2026-01-01T00:00:00Z" });
  if pending || started {
    checks.push(json!({
      "__typename": "StatusContext",
      "id": "cr-status",
      "context": "CodeRabbit",
      "state": if pending { "PENDING" } else { "SUCCESS" },
      "createdAt": "2026-01-01T00:00:01Z",
      "creator": { "login": "coderabbitai" }
    }));
  }
  let mut first = pr_node(1, checks, &[], &[], None);
  first["createdAt"] = json!("2026-01-01T00:00:00Z");
  let env = base_mock(first);
  let observed_secs = match mutant {
    | ReviewGateMutant::None => seconds,
    | ReviewGateMutant::ExtendGrace => seconds.saturating_sub(1),
  };
  let hours = observed_secs / 3600;
  let mins = (observed_secs % 3600) / 60;
  let secs = observed_secs % 60;
  let now = format!("2026-01-01T{hours:02}:{mins:02}:{secs:02}Z");
  let report = env.run_cli(&now).expect("review_gate CLI run must succeed");
  let actions = report["actions"].as_array().unwrap();
  let waits = report["waits"].as_array().unwrap();
  let arm_action = actions.iter().find(|a| a["kind"] == "arm" && a["pr"] == 1);
  let cli_arm = arm_action.is_some();
  let cli_label = if waits.iter().any(|w| w.as_str().is_some_and(|s| s.starts_with("#1 skipped: waiting for"))) {
    "wait"
  } else if arm_action.is_some_and(|a| a["reason"].as_str().is_some_and(|r| r.contains("60-minute"))) {
    "override"
  } else {
    "ready"
  };
  assert_eq!(cli_label, domain_label, "CLI and domain review_gate verdicts must agree");
  (cli_label.to_owned(), cli_arm)
}

fn replay_review_gate(mutant: ReviewGateMutant) -> Result<(), Divergence> {
  let traces: Value = serde_json::from_str(WORKFLOWS_JSON).unwrap();
  let inputs = traces["review_gate"]["inputs"].as_array().unwrap();
  let expected = traces["review_gate"]["expected"].as_array().unwrap();
  assert_eq!(inputs.len(), expected.len());
  for (step, (sample, exp)) in inputs.iter().zip(expected.iter()).enumerate() {
    let seconds = sample[0].as_u64().unwrap();
    let started = sample[1].as_bool().unwrap();
    let pending = sample[2].as_bool().unwrap();
    let green = sample[3].as_bool().unwrap();
    let exp_review = exp[0].as_str().unwrap().to_owned();
    let exp_arm = exp[1].as_bool().unwrap();
    let (actual_review, actual_arm) = observe_review_gate_step(seconds, started, pending, green, mutant);
    if exp_review != actual_review {
      return Err(Divergence {
        step,
        action: format!("sample({seconds})"),
        field: "review".into(),
        expected: exp_review,
        actual: actual_review,
      });
    }
    if exp_arm != actual_arm {
      return Err(Divergence {
        step,
        action: format!("sample({seconds})"),
        field: "arm".into(),
        expected: exp_arm.to_string(),
        actual: actual_arm.to_string(),
      });
    }
  }
  Ok(())
}

fn observe_review_scan_step(before: &[u64], after: &[u64], mutant: ReviewScanMutant) -> bool {
  let make_page1 = |open: &[u64]| {
    let mut first = pr_node(1, both_gates(), &[], &[true; 100], None);
    first["reviewThreads"]["totalCount"] = json!(101);
    first["reviewThreads"]["pageInfo"] = json!({ "hasNextPage": true, "endCursor": "more-threads" });
    first["reviewThreads"]["nodes"][0]["isResolved"] = json!(!open.contains(&1));
    first
  };
  let make_page2 = |open: &[u64]| {
    let mut last = pr_node(1, vec![], &[], &[!open.contains(&101)], None);
    last["reviewThreads"]["totalCount"] = json!(101);
    last["reviewThreads"]["nodes"][0]["id"] = json!("thread-100");
    last
  };
  let first_before = make_page1(before);
  let first_after = make_page1(after);
  let last_after = make_page2(after);
  let confirm_page = match mutant {
    | ReviewScanMutant::None => &first_after,
    | ReviewScanMutant::StaleConfirmation => &first_before,
  };

  let mut e = MockEnv::new();
  e.route_json(
    "more_threads",
    "cursor=more-threads",
    &json!({ "data": { "repository": { "pullRequest": last_after } } }),
  );
  e.route_indexed_json(
    "confirm_threads",
    "pullRequest(number:1){number headRefOid reviewThreads",
    0,
    &json!({ "data": { "repository": { "pullRequest": confirm_page } } }),
  );
  let base = base_mock(first_before);
  for (name, needle) in base.routes {
    let body = fs::read_to_string(base.dir.path().join(format!("resp_{name}"))).unwrap();
    e.route_raw(&name, &needle, &body);
  }

  match e.run_cli("2026-12-15T16:30:00Z") {
    | Ok(report) => report["actions"].as_array().unwrap().iter().any(|a| a["kind"] == "arm" && a["pr"] == 1),
    | Err(err) => {
      assert!(err.contains("review threads changed during pagination"), "unexpected review_scan error: {err}");
      false
    },
  }
}

fn replay_review_scan(mutant: ReviewScanMutant) -> Result<(), Divergence> {
  let traces: Value = serde_json::from_str(WORKFLOWS_JSON).unwrap();
  let inputs = traces["review_scan"]["inputs"].as_array().unwrap();
  let expected = traces["review_scan"]["expected"].as_array().unwrap();
  assert_eq!(inputs.len(), expected.len());
  for (step, (pair, exp)) in inputs.iter().zip(expected.iter()).enumerate() {
    let before: Vec<u64> = pair[0].as_array().unwrap().iter().map(|v| v.as_u64().unwrap()).collect();
    let after: Vec<u64> = pair[1].as_array().unwrap().iter().map(|v| v.as_u64().unwrap()).collect();
    let exp_arm = exp.as_bool().unwrap();
    let actual_arm = observe_review_scan_step(&before, &after, mutant);
    if exp_arm != actual_arm {
      return Err(Divergence {
        step,
        action: if step == 0 { "switch".into() } else { "stable".into() },
        field: "arm".into(),
        expected: exp_arm.to_string(),
        actual: actual_arm.to_string(),
      });
    }
  }
  Ok(())
}

#[test]
fn merge_line_replays() {
  assert_eq!(replay_merge_line(MergeLineMutant::None), Ok(()));
}

#[test]
fn merge_line_rejects_ignore_hold() {
  assert_eq!(
    replay_merge_line(MergeLineMutant::IgnoreHold),
    Err(Divergence {
      step: 9,
      action: "hold".into(),
      field: "arm".into(),
      expected: "false".into(),
      actual: "true".into(),
    })
  );
}

#[test]
fn merge_line_rejects_missing_checks() {
  assert_eq!(
    replay_merge_line(MergeLineMutant::MissingChecks),
    Err(Divergence {
      step: 3,
      action: "missingChecks".into(),
      field: "complete".into(),
      expected: "false".into(),
      actual: "true".into(),
    })
  );
}

#[test]
fn merge_line_rejects_stale_page() {
  assert_eq!(
    replay_merge_line(MergeLineMutant::StalePage),
    Err(Divergence {
      step: 10,
      action: "stalePage".into(),
      field: "complete".into(),
      expected: "false".into(),
      actual: "true".into(),
    })
  );
}

#[test]
fn review_gate_replays() {
  assert_eq!(replay_review_gate(ReviewGateMutant::None), Ok(()));
}

#[test]
fn review_gate_rejects_extend_grace() {
  assert_eq!(
    replay_review_gate(ReviewGateMutant::ExtendGrace),
    Err(Divergence {
      step: 1,
      action: "sample(900)".into(),
      field: "review".into(),
      expected: "ready".into(),
      actual: "wait".into(),
    })
  );
}

#[test]
fn review_scan_replays() {
  assert_eq!(replay_review_scan(ReviewScanMutant::None), Ok(()));
}

#[test]
fn review_scan_rejects_stale_confirmation() {
  assert_eq!(
    replay_review_scan(ReviewScanMutant::StaleConfirmation),
    Err(Divergence {
      step: 0,
      action: "switch".into(),
      field: "arm".into(),
      expected: "false".into(),
      actual: "true".into(),
    })
  );
}
