// SPDX-License-Identifier: Apache-2.0
use std::{cell::RefCell, fs, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use crate::{block, graph, list, pr, sha, Run};

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
struct Report {
  code: i32,
  warning: bool,
  summary: String,
}

struct Cli {
  override_code: Option<i32>,
  seen: Rc<RefCell<Report>>,
}

fn unpublished(size: usize) -> Run {
  let run = Run::new(size);
  let mut body = graph(size);
  for n in 1..=size {
    pr(&mut body, n)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
  }
  run.set("graph-default", body);
  run
}

fn move_head(r: &Run) {
  let mut moved = list(1);
  moved[0][0]["head"]["sha"] = json!(sha(2));
  let mut body = graph(1);
  pr(&mut body, 1)["headRefOid"] = json!(sha(2));
  pr(&mut body, 1)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(2));
  r.set("list2", moved);
  r.set("graph2", body);
}

impl Cli {
  fn refusal(&self, status: u16, setup: impl FnOnce(&Run)) {
    let run = unpublished(1);
    fs::write(run.0.join("post0"), format!("stderr:gh: HTTP {status}")).unwrap();
    setup(&run);
    self.observe(&run);
    assert_eq!(run.log("post").lines().count(), 1, "a refused write was retried");
    assert!(run.log("accepted").is_empty(), "GitHub accepted a refused write");
  }

  fn observe(&self, run: &Run) {
    let code = run.exit_code("workflow_run", json!({"action":"completed"}));
    let summary = run.log("summary");
    let outcome = [
      ("write refused (Current)", "refusedCurrent"),
      ("write refused (Stale)", "refusedStale"),
      ("write refused (Unverified)", "refusedMissing"),
      ("Fatal GitHub request failure (Write)", "writeDenied"),
      ("Listing or prior status unavailable", "readFailed"),
      ("not sent", "deferred"),
      ("delivery Blocked", "rejected"),
      ("delivery Overtakable", "awaiting"),
      ("no write in this run", "complete"),
    ]
    .into_iter()
    .find_map(|(marker, outcome)| summary.contains(marker).then_some(outcome))
    .unwrap_or_else(|| panic!("unexpected job summary: {summary}"));
    let warning = run.log("stdout").lines().any(|line| line.starts_with("::warning::"));
    self.seen.replace(Report { code: self.override_code.unwrap_or(code), warning, summary: outcome.into() });
  }
}

impl State<Cli> for Report {
  fn from_driver(driver: &Cli) -> Result<Self> {
    Ok(driver.seen.borrow().clone())
  }
}

impl Driver for Cli {
  type State = Report;

  fn step(&mut self, step: &Step) -> Result {
    switch!(step {
      init => { self.seen.replace(Report::default()); },
      complete => self.observe(&Run::new(1)),
      readFailed => {
        let r = Run::new(1);
        r.fail("list0");
        self.observe(&r);
      },
      writeDenied => {
        let r = unpublished(1);
        fs::write(r.0.join("post-default"), "stderr:gh: HTTP 403").unwrap();
        self.observe(&r);
        assert!(r.log("accepted").is_empty(), "GitHub accepted a denied write");
      },
      refusedCurrent => self.refusal(404, |_| {}),
      refusedStale => self.refusal(422, move_head),
      refusedMissing => self.refusal(422, |r| r.set("list2", list(0))),
      deferred => self.observe(&unpublished(138)),
      rejected => {
        let r = unpublished(1);
        let mut blocked = graph(1);
        block(&mut blocked, 1);
        r.set("graph2", blocked);
        r.fail("post1");
        self.observe(&r);
      },
      awaiting => {
        let r = unpublished(1);
        fs::write(r.0.join("post0"), "lost").unwrap();
        self.observe(&r);
      },
    })
  }
}

fn replay(action: &str, override_code: Option<i32>, seen: Rc<RefCell<Report>>) -> Result<()> {
  let config = Config {
    test_name: format!("reconcile {action} {override_code:?}"),
    gen_config: RunConfig {
      spec: "../specs/pr_readiness_reconcile.qnt".into(),
      main: None,
      init: None,
      step: Some(action.into()),
      max_samples: Some(1),
      max_steps: Some(1),
      seed: "0x1321".into(),
    },
  };
  run_test(Cli { override_code, seen }, config)
}

#[test]
fn missing_gh_is_fatal() {
  let r = Run::new(1);
  fs::rename(r.0.join("gh"), r.0.join("disabled")).unwrap();
  assert_eq!(r.exit_code("workflow_run", json!({"action":"completed"})), 1);
  assert!(r.log("summary").contains("Fatal GitHub request failure (Read)"));
  assert!(r.log("stderr").contains("Launch"));
}

#[test]
fn replays_reconcile_outcomes() {
  for action in [
    "complete",
    "readFailed",
    "deferred",
    "rejected",
    "awaiting",
    "writeDenied",
    "refusedCurrent",
    "refusedStale",
    "refusedMissing",
  ] {
    replay(action, None, Rc::default()).unwrap_or_else(|err| panic!("{action}: {err}"));
  }
}

#[test]
fn rejects_wrong_exit_codes() {
  for (action, wrong_code) in [("readFailed", 0), ("deferred", 1), ("refusedCurrent", 0), ("refusedStale", 1)] {
    let clean = Rc::default();
    replay(action, None, Rc::clone(&clean)).unwrap();
    let seen = Rc::default();
    let err = replay(action, Some(wrong_code), Rc::clone(&seen)).expect_err("wrong exit code survived");
    assert!(err.to_string().contains("State invariant failed"), "{action}: {err}");
    let mut expected = clean.borrow().clone();
    assert_ne!(expected.code, wrong_code, "{action} baseline exit");
    expected.code = wrong_code;
    assert_eq!(*seen.borrow(), expected, "{action} must differ only in the exit code");
  }
}

#[test]
fn first_write_denial_survives_reread_and_correction() {
  let r = unpublished(1);
  fs::write(r.0.join("post0"), "stderr:gh: HTTP 403").unwrap();
  let code = r.exit_code("workflow_run", json!({"action":"completed"}));
  assert!(r.log("list").lines().count() >= 3);
  assert!(r.log("accepted").contains("state=pending"));
  assert_eq!(code, 1, "a later correction hid the first 403");
  assert!(r.log("summary").contains("Fatal GitHub request failure (Write)"));
}

#[test]
fn refused_writes_on_current_heads_fail() {
  let mut codes = Vec::new();
  for status in ["Not Found (HTTP 404)", "Validation Failed (HTTP 422)"] {
    let r = unpublished(2);
    fs::write(r.0.join("post-default"), format!("stderr:gh: {status}")).unwrap();
    codes.push(r.exit_code("workflow_run", json!({"action":"completed"})));
    assert!(r.log("accepted").is_empty());
    assert!(r.log("post").lines().count() >= 2);
  }
  assert_eq!(codes, [1, 1], "current-head refusals (404, 422)");
}

#[test]
fn movement_does_not_excuse_a_refusal_on_a_shared_head() {
  let r = unpublished(1);
  fs::write(r.0.join("post0"), "stderr:gh: HTTP 422").unwrap();
  let mut members = list(2);
  let mut body = graph(2);
  for (n, head) in [(1, 2), (2, 1)] {
    members[0][n - 1]["head"]["sha"] = json!(sha(head));
    pr(&mut body, n)["headRefOid"] = json!(sha(head));
    pr(&mut body, n)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(head));
  }
  r.set("list2", members);
  r.set("graph2", body);
  assert_eq!(r.exit_code("workflow_run", json!({"action":"completed"})), 1);
  assert!(r.log("summary").contains("write refused (Current)"));
}

#[test]
fn fatal_write_takes_precedence_over_a_deferred_scan() {
  let r = unpublished(138);
  fs::write(r.0.join("post0"), "stderr:gh: HTTP 403").unwrap();
  r.set("list4", list(401));
  r.set("list5", list(401));
  assert_eq!(r.exit_code("workflow_run", json!({"action":"completed"})), 1);
  let summary = r.log("summary");
  assert!(summary.contains("Confirmation unavailable"));
  assert!(summary.contains("Fatal GitHub request failure (Write)"));
}
