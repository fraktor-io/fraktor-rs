// SPDX-License-Identifier: Apache-2.0
// Replays tools/xtask/specs/pr_readiness_retry.qnt through the `pr-readiness` binary. Each action
// is one CLI run against a scripted `gh`, and the state is what the run did: its listing
// invocations, the backoff its summary reports, its exit, its writes and its delivery state.
use std::{cell::RefCell, fs, rc::Rc, thread, time::Instant};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::Value;

use crate::{graph, pr, Run};

const SPEC: &str = "../specs/pr_readiness_retry.qnt";
const ACTIONS: [&str; 7] =
  ["slowRead", "recovered", "exhausted", "fatalRead", "reportedTransient", "writeTimeout", "lostWrite"];

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
struct Wire {
  listings: usize,
  waited: u64,
  result: String,
  sent: Vec<String>,
  delivery: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  /// GitHub reports a server error where the model times out, so the listing is not repeated.
  ReportedForTimeout,
  /// GitHub reports a server error where the model is denied permission.
  TransientForFatal,
  /// The reread does not show the write that timed out.
  UnobservedWrite,
}

#[derive(Default)]
struct Cli {
  wire: Wire,
  mutant: Option<Mutant>,
  seen: Rc<RefCell<Wire>>,
}

impl Cli {
  /// One run. `script` scripts the listing, one entry per attempt.
  fn listing(&mut self, script: &[&str]) {
    let r = Run::new(1);
    for (attempt, outcome) in script.iter().enumerate() {
      let response = match *outcome {
        | "timedOut" if self.mutant == Some(Mutant::ReportedForTimeout) => "stderr:gh: HTTP 502",
        | "fatal" if self.mutant == Some(Mutant::TransientForFatal) => "stderr:gh: HTTP 503",
        | "timedOut" => "delay",
        | "transient" => "stderr:gh: HTTP 503",
        | "fatal" => "stderr:gh: HTTP 403",
        | "slow" => {
          // Beyond the previous 3 s timeout, within the current read timeout.
          fs::write(r.0.join(format!("slow-list{attempt}")), "4000").unwrap();
          continue;
        },
        | "ok" => continue,
        | other => panic!("unknown outcome {other}"),
      };
      fs::write(r.0.join(format!("list{attempt}")), response).unwrap();
    }
    self.observe(&r);
  }

  /// One run whose success write times out after GitHub accepted it. `shown` says whether the
  /// reread shows that write.
  fn write_timeout(&mut self, shown: bool) {
    let r = Run::new(1);
    let mut unpublished = graph(1);
    pr(&mut unpublished, 1)["commits"]["nodes"][0]["commit"]["status"] = Value::Null;
    r.set("graph0", unpublished.clone());
    r.set("graph1", unpublished.clone());
    if !shown || self.mutant == Some(Mutant::UnobservedWrite) {
      r.set("graph-default", unpublished);
    }
    fs::write(r.0.join("post0"), "delay").unwrap();
    self.observe(&r);
  }

  fn observe(&mut self, r: &Run) {
    let started = Instant::now();
    let ok = r.sweep();
    let summary = r.log("summary");
    let waited = summary
      .lines()
      .find_map(|line| line.strip_prefix("Read retries after a timeout "))
      .and_then(|rest| rest.split(", ").nth(1)?.strip_suffix(" ms waited")?.parse().ok())
      .expect("retry summary");
    assert!(started.elapsed().as_millis() as u64 >= waited, "the run waited less than it reports");
    let stderr = r.log("stderr");
    let result = if ok && r.log("stdout").contains("::warning::") {
      "unconfirmed"
    } else if ok {
      "ok"
    } else if stderr.contains("Error: GitHub request timed out") {
      "timedOut"
    } else if stderr.contains("Error: Fatal") {
      "fatal"
    } else if stderr.contains("interrupted or rate limited") {
      "transient"
    } else {
      panic!("unexpected failure: {stderr}")
    };
    self.wire = Wire {
      listings: r.log("list").lines().count(),
      waited,
      result: result.into(),
      sent: r
        .log("post")
        .lines()
        .filter_map(|line| line.split(" -f ").nth(2)?.strip_prefix("state="))
        .map(Into::into)
        .collect(),
      delivery: summary
        .lines()
        .find_map(|line| line.split(" delivery ").nth(1))
        .map_or("Idle", |rest| rest.split(',').next().unwrap())
        .into(),
    };
    self.seen.replace(self.wire.clone());
  }
}

impl State<Cli> for Wire {
  fn from_driver(driver: &Cli) -> Result<Self> {
    Ok(driver.wire.clone())
  }
}

impl Driver for Cli {
  type State = Wire;

  fn step(&mut self, step: &Step) -> Result {
    switch!(step {
      init => self.wire = Wire { result: "none".into(), delivery: "Idle".into(), ..Wire::default() },
      slowRead => self.listing(&["slow", "ok", "ok"]),
      recovered => self.listing(&["timedOut", "ok", "ok"]),
      exhausted => self.listing(&["timedOut", "timedOut", "timedOut"]),
      fatalRead => self.listing(&["fatal", "ok", "ok"]),
      reportedTransient => self.listing(&["transient", "ok", "ok"]),
      writeTimeout => self.write_timeout(true),
      lostWrite => self.write_timeout(false),
    })
  }
}

fn config(action: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("retry {action}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: None,
      step: Some(action.into()),
      max_samples: Some(1),
      max_steps: Some(1),
      seed: "0x1057".into(),
    },
  }
}

fn replay(action: &str, mutant: Option<Mutant>, seen: Rc<RefCell<Wire>>) -> Result<()> {
  run_test(Cli { mutant, seen, ..Cli::default() }, config(action))
}

fn wire(listings: usize, result: &str, sent: &[&str], delivery: &str) -> Wire {
  Wire {
    listings,
    waited: 0,
    result: result.into(),
    sent: sent.iter().map(|s| s.to_string()).collect(),
    delivery: delivery.into(),
  }
}

#[test]
fn replays_every_retry_action() {
  // Each action is its own run, so the slow ones wait in parallel.
  thread::scope(|scope| {
    for action in ACTIONS {
      scope.spawn(move || replay(action, None, Rc::default()).unwrap_or_else(|err| panic!("{action}: {err:#}")));
    }
  });
}

/// Each mutant must diverge from the model, and the CLI state it reached must be the one the
/// mutation causes, so a broken harness cannot pass as a rejected mutant.
#[test]
fn rejects_retry_mutants() {
  thread::scope(|scope| {
    for (action, mutant, reached) in [
      ("recovered", Mutant::ReportedForTimeout, wire(1, "transient", &[], "Idle")),
      ("fatalRead", Mutant::TransientForFatal, wire(1, "transient", &[], "Idle")),
      ("writeTimeout", Mutant::UnobservedWrite, wire(3, "unconfirmed", &["success", "pending"], "Overtakable")),
    ] {
      scope.spawn(move || {
        let seen = Rc::default();
        let err = replay(action, Some(mutant), Rc::clone(&seen)).expect_err("mutant survived");
        assert!(err.to_string().contains("State invariant failed"), "{mutant:?}: {err:#}");
        assert_eq!(*seen.borrow(), reached, "{mutant:?}");
      });
    }
  });
}
