// SPDX-License-Identifier: Apache-2.0
// Replays ci_success_suite_isolation.qnt through the real `pr-readiness ci-success` (#1818).
// Each action runs a complete sweep over two unrelated open PRs (#1 and #2) and checks that
// an unreadable or over-limit suite on PR #1 never poisons PR #2, and that checkSuites and
// checkRuns past the 100-item GraphQL page limit are paged cleanly.
use std::{cell::RefCell, fs, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use super::{CORE, CREATED, READY};
use crate::{graph, pr, sha, Run};

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
struct Sweep {
  phase: usize,
  pr1:   String,
  pr2:   String,
}

#[derive(Default)]
struct Replay {
  sweep:    Sweep,
  mutant:   Option<(&'static str, usize, &'static str)>,
  observed: Rc<RefCell<(&'static str, Sweep)>>,
}

fn suite_node(id: usize, path: &str) -> Value {
  json!({
    "id": format!("S{id}"),
    "databaseId": id,
    "status": "COMPLETED",
    "conclusion": "SUCCESS",
    "workflowRun": {
      "databaseId": id,
      "event": "pull_request",
      "createdAt": READY,
      "file": { "path": path }
    }
  })
}

fn green_main_runs() -> Vec<Value> {
  let mut runs = CORE
    .iter()
    .zip(["SUCCESS", "SUCCESS", "SUCCESS", "SUCCESS", "SKIPPED"])
    .map(|(name, conclusion)| json!({"name": name, "status": "COMPLETED", "conclusion": conclusion}))
    .collect::<Vec<_>>();
  runs.push(json!({"name": "Fraktor CI Gate", "status": "COMPLETED", "conclusion": "SUCCESS"}));
  runs
}

fn tag_run(pr_number: usize) -> Value {
  json!({"name": format!("CI Success tag #{pr_number}"), "status": "COMPLETED", "conclusion": "SUCCESS"})
}

fn configure_pr(g: &mut Value, number: usize, suites: Vec<Value>, total: usize, cursor: Option<&str>) {
  let row = pr(g, number);
  row["isDraft"] = json!(false);
  row["createdAt"] = json!(CREATED);
  row["ready"] = json!({"nodes": [{"createdAt": READY}]});
  row["pushed"] = json!({"nodes": []});
  let commit = &mut row["commits"]["nodes"][0]["commit"];
  commit["status"] = Value::Null;
  let page_info = match cursor {
    | Some(end) => json!({"hasNextPage": true, "endCursor": end}),
    | None => json!({"hasNextPage": false}),
  };
  commit["checkSuites"] = json!({"totalCount": total, "pageInfo": page_info, "nodes": suites});
}

fn extract_status(accepted: &str, pr_number: usize) -> String {
  let prefix = format!("api repos/o/r/statuses/{} -f context=CI Success -f state=", sha(pr_number));
  let line = accepted.lines().find(|l| l.starts_with(&prefix)).unwrap_or_else(|| {
    panic!("missing accepted CI Success write for PR #{pr_number}: {accepted}");
  });
  line.strip_prefix(&prefix).unwrap().split_once(" -f description=").unwrap().0.to_owned()
}

impl Replay {
  fn observe(&mut self, action: &'static str) {
    let r = Run::new(2);
    let mut g = graph(2);
    let pr1_suites = vec![
      suite_node(11, ".github/workflows/main-pr-ci.yml"),
      suite_node(12, ".github/workflows/lean-verify.yml"),
      suite_node(13, ".github/workflows/pr-readiness-tests.yml"),
    ];
    let pr2_suites = vec![
      suite_node(21, ".github/workflows/main-pr-ci.yml"),
      suite_node(22, ".github/workflows/lean-verify.yml"),
      suite_node(23, ".github/workflows/pr-readiness-tests.yml"),
    ];
    configure_pr(&mut g, 2, pr2_suites, 3, None);

    let main_runs = green_main_runs();
    let checks_file = format!(
      "S11 {}\nS12 {}\nS13 {}\nS21 {}\nS22 {}\nS23 {}\n",
      json!(main_runs),
      json!([tag_run(1)]),
      json!([tag_run(1)]),
      json!(main_runs),
      json!([tag_run(2)]),
      json!([tag_run(2)]),
    );
    fs::write(r.0.join("checks"), checks_file).unwrap();

    match action {
      | "bothGreen" => configure_pr(&mut g, 1, pr1_suites, 3, None),
      | "pr1OverLimitCheckRuns" => {
        configure_pr(&mut g, 1, pr1_suites, 3, None);
        let truncated = json!({
          "databaseId": 11,
          "runs": {
            "totalCount": 101,
            "pageInfo": {"hasNextPage": false},
            "nodes": main_runs,
          }
        });
        fs::write(r.0.join("checks-node-S11"), truncated.to_string()).unwrap();
      },
      | "pr1PagedCheckRuns" => {
        configure_pr(&mut g, 1, pr1_suites, 3, None);
        let mut page1 = CORE
          .iter()
          .zip(["SUCCESS", "SUCCESS", "SUCCESS", "SUCCESS", "SKIPPED"])
          .map(|(name, conclusion)| json!({"name": name, "status": "COMPLETED", "conclusion": conclusion}))
          .collect::<Vec<_>>();
        for i in 0..95 {
          page1.push(json!({"name": format!("extra-{i}"), "status": "COMPLETED", "conclusion": "SUCCESS"}));
        }
        let first = json!({
          "databaseId": 11,
          "runs": {
            "totalCount": 101,
            "pageInfo": {"hasNextPage": true, "endCursor": "c1"},
            "nodes": page1,
          }
        });
        let second = json!({
          "data": {
            "node": {
              "databaseId": 11,
              "runs": {
                "totalCount": 101,
                "pageInfo": {"hasNextPage": false},
                "nodes": [{"name": "Fraktor CI Gate", "status": "COMPLETED", "conclusion": "SUCCESS"}],
              }
            }
          }
        });
        fs::write(r.0.join("checks-node-S11"), first.to_string()).unwrap();
        fs::write(r.0.join("checks-page-S11-c1"), second.to_string()).unwrap();
      },
      | "pr1PagedSuites" => {
        let mut page1 = vec![
          suite_node(12, ".github/workflows/lean-verify.yml"),
          suite_node(13, ".github/workflows/pr-readiness-tests.yml"),
        ];
        for i in 0..98 {
          page1.push(suite_node(1000 + i, ".github/workflows/other.yml"));
        }
        configure_pr(&mut g, 1, page1, 101, Some("p1-c1"));
        let page2 = json!({
          "data": {
            "repository": {
              "pullRequest": {
                "headRefOid": sha(1),
                "commits": {
                  "nodes": [{
                    "commit": {
                      "oid": sha(1),
                      "checkSuites": {
                        "totalCount": 101,
                        "pageInfo": {"hasNextPage": false},
                        "nodes": [suite_node(11, ".github/workflows/main-pr-ci.yml")]
                      }
                    }
                  }]
                }
              }
            }
          }
        });
        fs::write(r.0.join("suite-page-p1-c1"), page2.to_string()).unwrap();
      },
      | "pr1UnreadableSuites" => {
        configure_pr(&mut g, 1, pr1_suites, 101, None);
      },
      | other => panic!("unexpected action {other}"),
    }

    r.set("graph-default", g);
    if let Some((_, write_idx, replacement)) = self.mutant.filter(|(at, _, _)| *at == action) {
      fs::write(r.0.join(format!("mutate{write_idx}")), replacement).unwrap();
    }
    assert!(r.ci_sweep(), "{action}: {}", r.log("stderr"));
    let accepted = r.log("accepted");
    assert_eq!(accepted.lines().count(), 2, "{action}: expected 2 accepted writes: {accepted}");
    self.sweep =
      Sweep { phase: self.sweep.phase + 1, pr1: extract_status(&accepted, 1), pr2: extract_status(&accepted, 2) };
    *self.observed.borrow_mut() = (action, self.sweep.clone());
  }
}

impl State<Replay> for Sweep {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.sweep.clone())
  }
}

impl Driver for Replay {
  type State = Sweep;

  fn step(&mut self, step: &Step) -> Result {
    switch!(step {
      init => self.sweep = Sweep { phase: 0, pr1: "unpublished".into(), pr2: "unpublished".into() },
      bothGreen => self.observe("bothGreen"),
      pr1OverLimitCheckRuns => self.observe("pr1OverLimitCheckRuns"),
      pr1PagedCheckRuns => self.observe("pr1PagedCheckRuns"),
      pr1PagedSuites => self.observe("pr1PagedSuites"),
      pr1UnreadableSuites => self.observe("pr1UnreadableSuites"),
    })
  }
}

fn config(name: &str, max_steps: usize) -> Config<RunConfig> {
  Config {
    test_name:  name.into(),
    gen_config: RunConfig {
      spec:        "../specs/ci_success_suite_isolation.qnt".into(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(max_steps),
      seed:        "0x1818".into(),
    },
  }
}

#[test]
fn replays_suite_isolation_and_pagination() {
  let driver = Replay::default();
  let observed = Rc::clone(&driver.observed);
  run_test(driver, config("suite isolation", 5)).unwrap_or_else(|err| panic!("{err}: {:?}", observed.borrow()));
  assert_eq!(observed.borrow().1.phase, 5, "all 5 isolation and pagination scenes must run");
}

#[test]
fn rejects_cross_pr_suite_poisoning() {
  for (phase, action, write_idx, replacement, expected_pr1, expected_pr2) in [
    (2, "pr1OverLimitCheckRuns", 1, "pending", "pending", "pending"),
    (3, "pr1PagedCheckRuns", 0, "pending", "pending", "success"),
    (4, "pr1PagedSuites", 0, "pending", "pending", "success"),
    (5, "pr1UnreadableSuites", 1, "pending", "pending", "pending"),
  ] {
    let driver = Replay { mutant: Some((action, write_idx, replacement)), ..Replay::default() };
    let observed = Rc::clone(&driver.observed);
    let err = run_test(driver, config(action, phase)).expect_err("poisoned verdict survived");
    assert!(err.to_string().contains("State invariant failed"), "{action}: {err}");
    let (at, sweep) = &*observed.borrow();
    assert_eq!((*at, sweep.phase), (action, phase), "diverged at wrong step for {action}");
    assert_eq!((sweep.pr1.as_str(), sweep.pr2.as_str()), (expected_pr1, expected_pr2), "wrong verdicts for {action}");
  }
}

#[test]
fn partial_graphql_error_on_one_suite_leaves_other_prs_green() {
  for (errors, expected_pr1, expected_pr2) in [
    (json!([{"path": ["nodes", 0], "message": "Could not resolve to a node"}]), "pending", "success"),
    (json!([{"message": "upstream batch failure"}]), "pending", "pending"),
  ] {
    let r = Run::new(2);
    let mut g = graph(2);
    let pr1_suites = vec![
      suite_node(11, ".github/workflows/main-pr-ci.yml"),
      suite_node(12, ".github/workflows/lean-verify.yml"),
      suite_node(13, ".github/workflows/pr-readiness-tests.yml"),
    ];
    let pr2_suites = vec![
      suite_node(21, ".github/workflows/main-pr-ci.yml"),
      suite_node(22, ".github/workflows/lean-verify.yml"),
      suite_node(23, ".github/workflows/pr-readiness-tests.yml"),
    ];
    configure_pr(&mut g, 1, pr1_suites, 3, None);
    configure_pr(&mut g, 2, pr2_suites, 3, None);
    let main_runs = green_main_runs();
    let checks_file = format!(
      "S11 {}\nS12 {}\nS13 {}\nS21 {}\nS22 {}\nS23 {}\n",
      json!(main_runs),
      json!([tag_run(1)]),
      json!([tag_run(1)]),
      json!(main_runs),
      json!([tag_run(2)]),
      json!([tag_run(2)]),
    );
    fs::write(r.0.join("checks"), checks_file).unwrap();
    fs::write(r.0.join("checks-node-S11"), "null").unwrap();
    fs::write(r.0.join("checks-errors"), errors.to_string()).unwrap();
    r.set("graph-default", g);
    assert!(r.ci_sweep(), "{}", r.log("stderr"));
    let accepted = r.log("accepted");
    assert_eq!(extract_status(&accepted, 1), expected_pr1, "{errors}: {accepted}");
    assert_eq!(extract_status(&accepted, 2), expected_pr2, "{errors}: {accepted}");
  }
}

#[test]
fn per_pr_continuation_cap_isolates_excessive_pagination() {
  let r = Run::new(2);
  let mut g = graph(2);
  let pr2_suites = vec![
    suite_node(21, ".github/workflows/main-pr-ci.yml"),
    suite_node(22, ".github/workflows/lean-verify.yml"),
    suite_node(23, ".github/workflows/pr-readiness-tests.yml"),
  ];
  configure_pr(&mut g, 2, pr2_suites, 3, None);
  let main_runs = green_main_runs();
  let checks_file = format!(
    "S21 {}\nS22 {}\nS23 {}\n",
    json!(main_runs),
    json!([tag_run(2)]),
    json!([tag_run(2)]),
  );
  fs::write(r.0.join("checks"), checks_file).unwrap();

  let page0 = (0..100).map(|i| suite_node(1000 + i, ".github/workflows/other.yml")).collect::<Vec<_>>();
  configure_pr(&mut g, 1, page0, 600, Some("c1"));
  // Only provide continuation pages c1..=c4; c5 is intentionally absent so requesting it would fail.
  for page_idx in 1..=4 {
    let start = 1000 + page_idx * 100;
    let nodes = (0..100).map(|i| suite_node(start + i, ".github/workflows/other.yml")).collect::<Vec<_>>();
    let next_cursor = format!("c{}", page_idx + 1);
    let body = json!({
      "data": {
        "repository": {
          "pullRequest": {
            "headRefOid": sha(1),
            "commits": {
              "nodes": [{
                "commit": {
                  "oid": sha(1),
                  "checkSuites": {
                    "totalCount": 600,
                    "pageInfo": {"hasNextPage": true, "endCursor": next_cursor},
                    "nodes": nodes
                  }
                }
              }]
            }
          }
        }
      }
    });
    fs::write(r.0.join(format!("suite-page-c{page_idx}")), body.to_string()).unwrap();
  }
  r.set("graph-default", g);
  assert!(r.ci_sweep(), "{}", r.log("stderr"));
  let accepted = r.log("accepted");
  assert_eq!(extract_status(&accepted, 1), "pending", "capped PR #1 must be pending: {accepted}");
  assert_eq!(extract_status(&accepted, 2), "success", "unrelated PR #2 must remain success: {accepted}");
}

#[test]
fn tight_shared_budget_denies_continuation_without_poisoning_other_prs() {
  let total_prs = 155;
  let r = Run::new(total_prs);
  let mut g = graph(total_prs);
  let pr1_suites = vec![
    suite_node(11, ".github/workflows/main-pr-ci.yml"),
    suite_node(12, ".github/workflows/lean-verify.yml"),
    suite_node(13, ".github/workflows/pr-readiness-tests.yml"),
  ];
  let pr2_suites = vec![
    suite_node(21, ".github/workflows/main-pr-ci.yml"),
    suite_node(22, ".github/workflows/lean-verify.yml"),
    suite_node(23, ".github/workflows/pr-readiness-tests.yml"),
  ];
  configure_pr(&mut g, 1, pr1_suites, 3, None);
  configure_pr(&mut g, 2, pr2_suites, 3, None);
  // PRs #3..#155 are draft PRs already carrying a matching pending CI Success status (0 writes needed).
  for n in 3..=total_prs {
    configure_pr(&mut g, n, Vec::new(), 0, None);
    let row = pr(&mut g, n);
    row["isDraft"] = json!(true);
    row["commits"]["nodes"][0]["commit"]["status"] = json!({
      "contexts": [{
        "context": "CI Success",
        "state": "PENDING",
        "description": format!("#{n} Awaiting this PR's Main PR CI, Lean Verify and readiness test runs since Ready or a push")
      }]
    });
  }
  let main_runs = green_main_runs();
  let checks_file = format!(
    "S11 {}\nS12 {}\nS13 {}\nS21 {}\nS22 {}\nS23 {}\n",
    json!(main_runs),
    json!([tag_run(1)]),
    json!([tag_run(1)]),
    json!(main_runs),
    json!([tag_run(2)]),
    json!([tag_run(2)]),
  );
  fs::write(r.0.join("checks"), checks_file).unwrap();
  // PR #1's Main suite needs a continuation page, but checks-page-S11-c1 is intentionally absent:
  // with 155 open PRs reserved, gh_continuation must deny it before calling gh or setting limited.
  let first = json!({
    "databaseId": 11,
    "runs": {
      "totalCount": 101,
      "pageInfo": {"hasNextPage": true, "endCursor": "c1"},
      "nodes": main_runs,
    }
  });
  fs::write(r.0.join("checks-node-S11"), first.to_string()).unwrap();
  r.set("graph-default", g);
  assert!(r.ci_sweep(), "{}", r.log("stderr"));
  let accepted = r.log("accepted");
  assert_eq!(extract_status(&accepted, 1), "pending", "budget-denied continuation must hold PR #1 pending: {accepted}");
  assert_eq!(extract_status(&accepted, 2), "success", "unrelated PR #2 must still publish success: {accepted}");
}
