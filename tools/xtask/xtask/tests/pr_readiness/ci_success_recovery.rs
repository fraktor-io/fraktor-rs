// SPDX-License-Identifier: Apache-2.0
// Each action observes a complete CLI sweep. The mock records the accepted writes in order,
// including the pending whose response was lost. The summary exposes the remaining delivery risk.
use std::{cell::RefCell, fs, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use super::CREATED;
use crate::{block, graph, list, pr, sha, Run};

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
struct Sweep {
  phase: usize,
  accepted: Vec<String>,
  lost: bool,
  overtakable: bool,
  warning: bool,
}

#[derive(Default)]
struct Replay {
  sweep: Sweep,
  mutant: Option<(&'static str, &'static str)>,
  observed: Rc<RefCell<(&'static str, Sweep)>>,
}

fn shared_head() -> Value {
  let mut g = graph(2);
  for number in 1..=2 {
    let row = pr(&mut g, number);
    row["headRefOid"] = json!(sha(1));
    row["isDraft"] = json!(false);
    row["createdAt"] = json!(CREATED);
    row["ready"] = json!({"nodes":[]});
    row["pushed"] = json!({"nodes":[]});
    let commit = &mut row["commits"]["nodes"][0]["commit"];
    commit["oid"] = json!(sha(1));
    commit["status"] = Value::Null;
    commit["checkSuites"] = json!({"totalCount":0,"pageInfo":{"hasNextPage":false},"nodes":[]});
  }
  g
}

impl Replay {
  fn observe(&mut self, action: &'static str, mixed: bool) {
    let r = Run::new(2);
    let mut members = list(2);
    members[0][1]["head"]["sha"] = json!(sha(1));
    r.set("list-default", members);
    let mut blocked = shared_head();
    block(&mut blocked, 1);
    r.set("graph0", blocked.clone());
    r.set("graph1", blocked);
    r.set("graph2", shared_head());
    fs::write(r.0.join("post1"), "lost").unwrap();
    let mut reread = shared_head();
    if mixed {
      // Both rows are pending. Only the second review read is inconclusive.
      pr(&mut reread, 2)["mergeable"] = json!("UNKNOWN");
    }
    r.set("graph-default", reread);
    if let Some((_, state)) = self.mutant.filter(|(at, _)| *at == action) {
      fs::write(r.0.join("mutate2"), state).unwrap();
    }
    assert!(r.ci_sweep(), "{}", r.log("stderr"));
    let summary = r.log("summary");
    assert_eq!(summary.contains("Mergeability pending (recalculating)"), mixed, "{action}: {summary}");
    for number in 1..=2 {
      assert!(summary.contains(&format!("#{number} {} observed pending", sha(1))), "{action}: {summary}");
    }
    let accepted = r
      .log("accepted")
      .lines()
      .map(|line| {
        assert!(line.contains(&format!("/statuses/{} ", sha(1))) && line.contains("context=CI Success"), "{line}");
        line.split_whitespace().find_map(|s| s.strip_prefix("state=")).unwrap().to_owned()
      })
      .collect();
    self.sweep = Sweep {
      phase: self.sweep.phase + 1,
      accepted,
      lost: summary.contains("pending response lost or rejected"),
      overtakable: summary.contains("delivery Overtakable"),
      warning: r.log("stdout").contains("::warning::"),
    };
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
      init => self.sweep = Sweep::default(),
      clearReread => self.observe("clearReread", false),
      mixedReread => self.observe("mixedReread", true),
    })
  }
}

fn config(name: &str) -> Config<RunConfig> {
  Config {
    test_name: name.into(),
    gen_config: RunConfig {
      spec: "../specs/ci_success_recovery.qnt".into(),
      main: None,
      init: None,
      step: None,
      max_samples: Some(1),
      max_steps: Some(2),
      seed: "0x1563".into(),
    },
  }
}

#[test]
fn replays_lost_pending() {
  let driver = Replay::default();
  let observed = Rc::clone(&driver.observed);
  run_test(driver, config("lost pending")).unwrap_or_else(|err| panic!("{err:#}: {:?}", observed.borrow()));
  assert_eq!(observed.borrow().1.phase, 2, "both rereads must run");
}

#[test]
fn rejects_inverted_corrections() {
  for (phase, action, replacement) in [(1, "clearReread", "failure"), (2, "mixedReread", "pending")] {
    let driver = Replay { mutant: Some((action, replacement)), ..Replay::default() };
    let observed = Rc::clone(&driver.observed);
    let err = run_test(driver, config(action)).expect_err("incorrect correction survived");
    assert!(err.to_string().contains("State invariant failed"), "{action}: {err:#}");
    let (at, sweep) = &*observed.borrow();
    assert_eq!((*at, sweep.phase), (action, phase), "first divergent reread");
    assert_eq!(sweep.accepted, ["failure", "pending", replacement], "{action} changed the wrong write");
    assert!(sweep.lost && sweep.overtakable && sweep.warning, "{action} changed delivery evidence");
  }
}
