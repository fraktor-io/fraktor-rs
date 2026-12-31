// SPDX-License-Identifier: Apache-2.0
//! Replays `tools/xtask/specs/boundary/draft_ready_skipped_ci_boundary.qnt` on
//! `draft_ready::Snapshot::eligible`, which decides whether a Draft becomes Ready.
//!
//! The driver keeps the newest end of each check of the model. For `Ask` it writes the checks as
//! GitHub reports them and reads the answer. A negative control hands over other checks than the
//! model has, so that the decision is the one of a rule that lacks a part.

use std::{cell::RefCell, collections::BTreeMap, rc::Rc};

use draft_ready::{Nodes, Snapshot};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};

const SPEC: &str = "specs/boundary/draft_ready_skipped_ci_boundary.qnt";
const MAIN: &str = "draft_ready_skipped_ci_boundary";
const SEED: &str = "0x2026";
const WALKS: usize = 200;
const STEPS: usize = 12;
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 6] = [
  ("idleDraftTest", 2),
  ("startedDraftTest", 14),
  ("stoppedRunTest", 10),
  ("otherWorkflowTest", 3),
  ("unsettledCheckTest", 8),
  ("bugEvidenceTest", 7),
];

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Check {
  MainGate,
  RunCi,
  PrCiJobs,
  CodeJobs,
  LeanGate,
  LeanChanges,
  DocsGate,
  DocChanges,
  BugEvidence,
}

impl Check {
  /// The workflow of the check, and the names under which GitHub lists it.
  fn names(self) -> (&'static str, &'static [&'static str]) {
    match self {
      | Self::MainGate => ("Main PR CI", &["Fraktor CI Gate"]),
      | Self::RunCi => ("Main PR CI", &["Run CI"]),
      | Self::PrCiJobs => ("Main PR CI", &["Run CI / pr-ci-jobs"]),
      | Self::CodeJobs => ("Main PR CI", &["Run CI / fast-gates", "Run CI / windows", "Run CI / id-allocator"]),
      | Self::LeanGate => ("Lean Verify", &["Lean Verify Gate"]),
      | Self::LeanChanges => ("Lean Verify", &["Detect Lean Changes"]),
      | Self::DocsGate => ("Docs CI", &["Docs CI Gate"]),
      | Self::DocChanges => ("Docs CI", &["Detect doc changes"]),
      | Self::BugEvidence => ("Bug PR MBT", &["Bug PR MBT evidence"]),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum End {
  Absent,
  Running,
  Passed,
  Skipped,
  Failed,
  SkippedElsewhere,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Answer {
  Unasked,
  Promoted,
  Held,
}

/// The part of the model that the decision answers. The checks go in as arguments.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  answer: Answer,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Seen,
}

/// A part of the rule that the decision under test does not have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  SkipIsNoEvidence,
  GateAlone,
  OriginUnseen,
  BugSkipped,
}

type Ends = BTreeMap<Check, End>;
type Log = Rc<RefCell<Vec<(String, Answer)>>>;

fn idle() -> Ends {
  [
    (Check::MainGate, End::Skipped),
    (Check::RunCi, End::Skipped),
    (Check::PrCiJobs, End::Absent),
    (Check::CodeJobs, End::Absent),
    (Check::LeanGate, End::Skipped),
    (Check::LeanChanges, End::Skipped),
    (Check::DocsGate, End::Skipped),
    (Check::DocChanges, End::Skipped),
    (Check::BugEvidence, End::Passed),
  ]
  .into()
}

fn check_run(name: &str, workflow: &str, end: End) -> Option<Value> {
  let (status, conclusion, workflow) = match end {
    | End::Absent => return None,
    | End::Running => ("IN_PROGRESS", None, workflow),
    | End::Passed => ("COMPLETED", Some("SUCCESS"), workflow),
    | End::Skipped => ("COMPLETED", Some("SKIPPED"), workflow),
    | End::Failed => ("COMPLETED", Some("FAILURE"), workflow),
    | End::SkippedElsewhere => ("COMPLETED", Some("SKIPPED"), "another workflow"),
  };
  Some(json!({
    "__typename": "CheckRun", "name": name, "status": status, "conclusion": conclusion,
    "checkSuite": {"workflowRun": {"event": "pull_request", "workflow": {"name": workflow}}}
  }))
}

/// An open Draft that every other rule lets through, with the checks `ends`.
fn draft(ends: &Ends) -> Snapshot {
  let mut checks = Nodes::new();
  checks.insert(
    "reviewer".into(),
    json!({"__typename": "CheckRun", "name": "CodeRabbit", "status": "COMPLETED", "conclusion": "SUCCESS"}),
  );
  for (check, end) in ends {
    let (workflow, names) = check.names();
    for name in names {
      if let Some(run) = check_run(name, workflow, *end) {
        checks.insert((*name).into(), run);
      }
    }
  }
  Snapshot {
    pr: json!({
      "state": "OPEN", "isDraft": true, "baseRefName": "main", "mergeable": "MERGEABLE",
      "headRepository": {"nameWithOwner": "fraktor-io/fraktor-rs"}, "headRefOid": "head",
      "commits": {"nodes": [{"commit": {"oid": "head"}}]}, "timelineItems": {"nodes": []}
    }),
    labels: Nodes::new(),
    checks,
    threads: Nodes::new(),
  }
}

struct Replay {
  fault: Option<Fault>,
  ends: Ends,
  answer: Answer,
  log: Log,
}

impl Replay {
  /// The checks that the decision gets. A fault hides the difference that its rule finds.
  fn handed_over(&self) -> Ends {
    let mut ends = self.ends.clone();
    match self.fault {
      | None => {},
      | Some(Fault::SkipIsNoEvidence) => ends.retain(|_, end| *end != End::Skipped),
      | Some(Fault::GateAlone) => {
        for (gate, first_job) in
          [(Check::MainGate, Check::RunCi), (Check::LeanGate, Check::LeanChanges), (Check::DocsGate, Check::DocChanges)]
        {
          if ends[&gate] == End::Skipped {
            ends.insert(first_job, End::Skipped);
          }
        }
      },
      | Some(Fault::OriginUnseen) => {
        for end in ends.values_mut().filter(|end| **end == End::SkippedElsewhere) {
          *end = End::Skipped;
        }
      },
      | Some(Fault::BugSkipped) => {
        if ends[&Check::BugEvidence] == End::Skipped {
          ends.insert(Check::BugEvidence, End::Passed);
        }
      },
    }
    ends
  }
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).cloned();
  let value = value.unwrap_or_else(|| panic!("{}: no argument `{name}`", step.action_taken));
  T::deserialize(value).unwrap_or_else(|err| panic!("{}: {name}: {err}", step.action_taken))
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(View { seen: Seen { answer: driver.answer } })
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    self.answer = Answer::Unasked;
    match step.action_taken.as_str() {
      | "Init" => self.ends = idle(),
      | "Report" => {
        self.ends.insert(pick(step, "check"), pick(step, "end"));
      },
      | "Ask" => {
        self.answer = if draft(&self.handed_over()).eligible() { Answer::Promoted } else { Answer::Held };
      },
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), self.answer));
    Ok(())
  }
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (Result<()>, Vec<(String, Answer)>) {
  let log = Log::default();
  let driver = Replay { fault, ends: idle(), answer: Answer::Unasked, log: Rc::clone(&log) };
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(WALKS),
      max_steps: Some(STEPS),
      seed,
    };
    run_test(driver, Config { test_name, gen_config })
  } else {
    let gen_config = TestConfig { spec, main, test: name.into(), max_samples: Some(1), seed };
    run_test(driver, Config { test_name, gen_config })
  };
  let log = log.borrow().clone();
  (result, log)
}

/// The step at which the replay of `run` stops under `fault`, with the answer of the model and of
/// the decision.
fn divergence(run: &str, fault: Fault) -> (usize, String, Answer, Answer) {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err:#}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a decision without the rule must not match the model");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?} on {run}: {error:#}");
  let step = log.len() - 1;
  (step, log[step].0.clone(), wanted[step].1, log[step].1)
}

#[test]
fn replays_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let (result, log) = replay(run, None);
    result.unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.len(), states, "{run} must replay from its first state to its last");
  }
  let (result, log) = replay("init", None);
  result.unwrap_or_else(|err| panic!("random walks: {err:#}"));
  assert_eq!(log.len(), WALKS * (STEPS + 1));
  for answer in [Answer::Promoted, Answer::Held] {
    assert!(log.iter().any(|(_, seen)| *seen == answer), "the walks never reach {answer:?}");
  }
}

/// The rule before a Draft skipped these workflows: no Draft would ever be promoted.
#[test]
fn skip_that_is_no_evidence_diverges() {
  assert_eq!(
    divergence("idleDraftTest", Fault::SkipIsNoEvidence),
    (1, "Ask".to_owned(), Answer::Promoted, Answer::Held)
  );
}

#[test]
fn accept_skipped_gate_alone_diverges() {
  assert_eq!(divergence("stoppedRunTest", Fault::GateAlone), (2, "Ask".to_owned(), Answer::Held, Answer::Promoted));
}

#[test]
fn accept_skip_of_another_workflow_diverges() {
  assert_eq!(
    divergence("otherWorkflowTest", Fault::OriginUnseen),
    (2, "Ask".to_owned(), Answer::Held, Answer::Promoted)
  );
}

#[test]
fn accept_skipped_bug_evidence_diverges() {
  assert_eq!(divergence("bugEvidenceTest", Fault::BugSkipped), (2, "Ask".to_owned(), Answer::Held, Answer::Promoted));
}
