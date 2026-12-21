// SPDX-License-Identifier: Apache-2.0
use std::{
  cell::RefCell,
  collections::BTreeMap,
  fs,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
  },
  thread,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use crate::{block, graph, list, pr, sha, Run};

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
struct Report {
  code: i32,
  attempts: usize,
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
  fn write(&self, status: u16, oid: u16, secondary: bool, responses: usize) {
    let run = unpublished(1);
    let suffix = if secondary {
      ":1:secondary"
    } else if status == 429 {
      ":1"
    } else {
      ""
    };
    for index in 0..responses {
      fs::write(run.0.join(format!("post{index}")), format!("http:{status}{suffix}")).unwrap();
    }
    match oid {
      | 0 => run.set("list2", list(0)),
      | 1 => {},
      | 2 => move_head(&run),
      | _ => panic!("unexpected PR head {oid}"),
    }
    self.observe(&run);
    let mut report = self.seen.borrow_mut();
    report.attempts = run.log("post").lines().count();
    assert_eq!(run.log("accepted").lines().count(), usize::from(report.summary == "published"), "HTTP {status}");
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
      ("delivery Settled", "published"),
      ("delivery Blocked", "rejected"),
      ("delivery Overtakable", "awaiting"),
      ("no write in this run", "complete"),
    ]
    .into_iter()
    .find_map(|(marker, outcome)| summary.contains(marker).then_some(outcome))
    .unwrap_or_else(|| panic!("unexpected job summary: {summary}"));
    let warning = run.log("stdout").lines().any(|line| line.starts_with("::warning::"));
    self.seen.replace(Report {
      attempts: 0,
      code: self.override_code.unwrap_or(code),
      warning,
      summary: outcome.into(),
    });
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
        fs::write(r.0.join("post-default"), "stderr:gh: Bad credentials").unwrap();
        self.observe(&r);
        assert!(r.log("accepted").is_empty(), "GitHub accepted a denied write");
      },
      write(status: u16, oid: u16, secondary: bool, repeats: usize) => self.write(status, oid, secondary, repeats),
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

fn baseline_report(action: &str) -> Report {
  static BASELINE: OnceLock<Mutex<BTreeMap<String, Arc<OnceLock<Report>>>>> = OnceLock::new();
  let cell = {
    let mut map = BASELINE.get_or_init(|| Mutex::new(BTreeMap::new())).lock().unwrap();
    Arc::clone(map.entry(action.to_owned()).or_insert_with(|| Arc::new(OnceLock::new())))
  };
  cell
    .get_or_init(|| {
      let seen = Rc::default();
      replay(action, None, Rc::clone(&seen)).unwrap_or_else(|err| panic!("{action}: {err:#}"));
      let report = seen.borrow().clone();
      report
    })
    .clone()
}

fn run_parallel<T: Sync>(items: &[T], f: impl Fn(&T) + Sync) {
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8)).min(items.len().max(1));
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| loop {
        let idx = next.fetch_add(1, Ordering::Relaxed);
        let Some(item) = items.get(idx) else {
          break;
        };
        f(item);
      });
    }
  });
}

#[test]
fn replays_reconcile_outcomes() {
  let mut actions: Vec<String> =
    ["complete", "readFailed", "deferred", "rejected", "awaiting", "writeDenied"].into_iter().map(str::to_owned).collect();
  for (status, oid) in [(199, 1), (200, 1), (201, 1), (299, 1), (300, 1), (422, 0)].into_iter().chain(refusal_cases()) {
    actions.push(format!("write(Set({status}),Set({oid}),Set(false),Set(3))"));
  }
  for (status, secondary, count, oid) in [
    (403, true, 1, 1),
    (403, true, 3, 1),
    (403, true, 3, 2),
    (429, false, 2, 1),
    (502, false, 1, 1),
    (503, false, 2, 1),
    (504, false, 1, 1),
    (500, false, 1, 1),
  ] {
    actions.push(format!("write(Set({status}),Set({oid}),Set({secondary}),Set({count}))"));
  }
  run_parallel(&actions, |action| {
    let _ = baseline_report(action);
  });
}

fn refusal_cases() -> impl Iterator<Item = (u16, u16)> {
  [400, 403, 404, 409, 410, 422, 429, 503].into_iter().flat_map(|status| [(status, 1), (status, 2)])
}

#[test]
fn rejects_wrong_exit_codes() {
  let mut cases: Vec<(String, i32)> = vec![("readFailed".into(), 0), ("deferred".into(), 1)];
  for (status, oid) in refusal_cases() {
    cases.push((format!("write(Set({status}),Set({oid}),Set(false),Set(3))"), i32::from(oid == 2)));
  }
  run_parallel(&cases, |(action, wrong_code)| reject_exit(action, *wrong_code));
}

fn reject_exit(action: &str, wrong_code: i32) {
  let mut expected = baseline_report(action);
  let seen = Rc::default();
  let err = replay(action, Some(wrong_code), Rc::clone(&seen)).expect_err("wrong exit code survived");
  assert!(err.to_string().contains("State invariant failed"), "{action}: {err:#}");
  assert_ne!(expected.code, wrong_code, "{action} baseline exit");
  expected.code = wrong_code;
  assert_eq!(*seen.borrow(), expected, "{action} must differ only in the exit code");
}

#[test]
fn first_write_denial_survives_reread_and_correction() {
  for denial in ["HTTP 403", "Bad credentials"] {
    let r = unpublished(2);
    fs::write(r.0.join("post0"), format!("stderr:gh: {denial}")).unwrap();
    fs::write(r.0.join("post1"), "lost").unwrap();
    let code = r.exit_code("workflow_run", json!({"action":"completed"}));
    assert!(r.log("list").lines().count() >= 3);
    assert!(r.log("accepted").contains("state=pending"));
    assert_eq!(code, 1, "a later correction hid the first {denial}");
    assert!(r.log("summary").contains("Fatal GitHub request failure (Write)"));
  }
}

#[test]
fn refused_writes_on_current_heads_fail() {
  let mut codes = Vec::new();
  let statuses = [100, 300, 400, 401, 403, 404, 409, 410, 422, 500, 599];
  for status in statuses {
    let r = unpublished(2);
    fs::write(r.0.join("post-default"), format!("stderr:gh: Request failed (HTTP {status})")).unwrap();
    codes.push(r.exit_code("workflow_run", json!({"action":"completed"})));
    assert!(r.log("accepted").is_empty());
    assert_eq!(r.log("post").lines().count(), 2, "HTTP {status} should block both SHAs");
  }
  assert_eq!(codes, vec![1; statuses.len()], "current-head refusals {statuses:?}");
}

#[test]
fn retryable_refusals_stop_after_three_posts() {
  for response in ["http:429:1", "http:403:1:secondary", "http:502", "stderr:gh: HTTP 503", "http:504"] {
    let r = unpublished(1);
    for index in 0..3 {
      fs::write(r.0.join(format!("post{index}")), response).unwrap();
    }
    let code = r.exit_code("workflow_run", json!({"action":"completed"}));
    assert_eq!(r.log("post").lines().count(), 3, "{response} attempts");
    assert_eq!(code, 1, "{response} exhausted");
    assert!(r.log("summary").contains("Status write retries after a transient refusal 2"));
    assert!(r.log("summary").contains("write refused (Current)"));
    assert!(r.log("accepted").is_empty());
  }
}

#[test]
fn retry_after_beyond_budget_keeps_the_refusal() {
  for (moved, expected) in [(false, "Current"), (true, "Stale")] {
    let r = unpublished(1);
    fs::write(r.0.join("post0"), "http:429:600").unwrap();
    if moved {
      move_head(&r);
    }
    assert_eq!(r.exit_code("workflow_run", json!({"action":"completed"})), i32::from(!moved));
    assert_eq!(r.log("post").lines().count(), 1);
    assert!(r.log("summary").contains(&format!("write refused ({expected})")));
  }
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

#[test]
fn every_pr_on_a_refused_sha_must_be_observed_after_movement() {
  let r = unpublished(2);
  let mut members = list(2);
  members[0][1]["head"]["sha"] = json!(sha(1));
  let mut body = graph(2);
  pr(&mut body, 2)["headRefOid"] = json!(sha(1));
  pr(&mut body, 2)["commits"]["nodes"][0]["commit"]["oid"] = json!(sha(1));
  r.set("list-default", members);
  r.set("graph-default", body);
  fs::write(r.0.join("post0"), "stderr:gh: HTTP 422").unwrap();
  move_head(&r);
  assert_eq!(r.exit_code("workflow_run", json!({"action":"completed"})), 1);
  assert!(r.log("summary").contains("write refused (Unverified)"));
}
