// SPDX-License-Identifier: Apache-2.0
// Replays tools/xtask/specs/pr_readiness_merge_group.qnt through the `pr-readiness merge-group`
// binary. Each action is one merge group run; the state is what the run published on the group
// head and how it exited.
use std::{cell::RefCell, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  *,
};
use serde_json::{json, Value};

use crate::{block, graph, Run};

const SPEC: &str = "../specs/pr_readiness_merge_group.qnt";
const ACTIONS: [&str; 7] = [
  "invalidEvent",
  "unreadableEvidence",
  "clearQueued",
  "settledQueued",
  "blockedQueued",
  "pendingQueued",
  "errorQueued",
];
const CLEAR: &str = "refs/heads/gh-readonly-queue/main/pr-1-";
const UNREADABLE: &str = "Readiness unavailable: PR evidence could not be read";
const STILL_PENDING: &str = "Readiness unavailable: still pending after";

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
  outcome:       String,
  status:        String,
  exit_ok:       bool,
  posted:        bool,
  event_valid:   bool,
  evidence_read: bool,
  verdict:       String,
  reads:         u64,
  read_step:     String,
}

impl Wire {
  fn idle() -> Self {
    Self {
      outcome:       "none".into(),
      status:        "none".into(),
      exit_ok:       true,
      posted:        false,
      event_valid:   false,
      evidence_read: false,
      verdict:       "none".into(),
      reads:         0,
      read_step:     "none".into(),
    }
  }
}

/// The queued PR as each read sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Queued {
  Clear,
  Blocked,
  /// GitHub recalculates mergeability for the first read only.
  RecalculatingOnce,
  /// GitHub recalculates mergeability for every read.
  RecalculatingThroughout,
  /// Mergeability is a value the readiness verdict treats as an error.
  Broken,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  /// An invalid event writes a status instead of publishing nothing.
  RefuseWrites,
  /// Unreadable evidence publishes `error` and still exits successfully.
  ErrorSucceeds,
  /// A blocked queued PR publishes `success` instead of `failure`.
  BlockedSucceeds,
  /// A readable queued PR exits successfully without publishing.
  ClearFails,
  /// A PR still recalculating after every re-read leaves `pending` on the group head.
  PendingPublished,
  /// An error verdict is published and the run still exits successfully.
  ErrorVerdictSucceeds,
}

struct Cli {
  wire:   Wire,
  mutant: Option<Mutant>,
  seen:   Rc<RefCell<Wire>>,
}

impl Default for Cli {
  fn default() -> Self {
    Self { wire: Wire::idle(), mutant: None, seen: Rc::default() }
  }
}

fn field(line: &str, key: &str) -> String {
  line.split(" -f ").find_map(|part| part.strip_prefix(key)).expect("status field").to_owned()
}

fn event() -> Value {
  json!({
    "merge_group": {
      "head_sha": format!("{:040x}", 777),
      "base_sha": format!("{:040x}", 999),
      "head_ref": format!("{CLEAR}{}", "b".repeat(40)),
    }
  })
}

impl Cli {
  /// Runs one merge group command. `event_valid` chooses between an event that names the queued
  /// PR and an unrelated payload; `evidence_read` chooses between readable PR evidence and a
  /// GraphQL error; `queued` is the PR as each read sees it.
  fn observe(&mut self, event_valid: bool, evidence_read: bool, queued: Queued) {
    let r = Run::new(1);
    if event_valid && evidence_read {
      let mut body = graph(1);
      if queued == Queued::Blocked {
        block(&mut body, 1);
      }
      let mut recalculating = body.clone();
      recalculating["data"]["repository"]["p1"]["mergeable"] = json!("UNKNOWN");
      match queued {
        | Queued::Clear | Queued::Blocked => r.set("graph-default", body),
        | Queued::RecalculatingOnce => {
          r.set("graph0", recalculating);
          r.set("graph-default", body);
        },
        | Queued::RecalculatingThroughout => r.set("graph-default", recalculating),
        | Queued::Broken => {
          body["data"]["repository"]["p1"]["mergeable"] = json!("BOGUS");
          r.set("graph-default", body);
        },
      }
    } else if event_valid {
      r.set("graph-default", json!({"errors": [{"message": "partial response"}]}));
    }
    let event = if event_valid { event() } else { json!({}) };
    let code = r.exit_code_of("merge-group", "merge_group", event);
    let log = r.log("post");
    let line = log.lines().last();
    let status = line.map_or_else(|| "none".to_owned(), |line| field(line, "state="));
    let description = line.map_or_else(String::new, |line| field(line, "description="));
    let outcome = match line {
      | None => "refuse",
      | Some(_) if description.starts_with(UNREADABLE) => "publishError",
      | Some(_) => "publish",
    };
    let published = outcome == "publish";
    let verdict = match outcome {
      | "publish" if description.starts_with(STILL_PENDING) => "pending".to_owned(),
      | "publish" => status.clone(),
      | _ => "none".to_owned(),
    };
    let mut wire = Wire {
      outcome: outcome.into(),
      status,
      exit_ok: code == 0,
      posted: line.is_some(),
      event_valid,
      evidence_read,
      verdict,
      reads: if published { r.log("graph").lines().count() as u64 } else { 0 },
      read_step: match (published, code == 0) {
        | (false, _) => "none",
        | (true, true) => "publish",
        | (true, false) => "fail",
      }
      .into(),
    };
    match (self.mutant, queued, outcome) {
      | (Some(Mutant::RefuseWrites), _, "refuse") => {
        wire.status = "error".into();
        wire.posted = true;
      },
      | (Some(Mutant::ErrorSucceeds), _, "publishError") => wire.exit_ok = true,
      | (Some(Mutant::BlockedSucceeds), Queued::Blocked, "publish") => wire.status = "success".into(),
      | (Some(Mutant::ClearFails), Queued::Clear, "publish") => wire.exit_ok = false,
      | (Some(Mutant::PendingPublished), Queued::RecalculatingThroughout, "publish") => wire.status = "pending".into(),
      | (Some(Mutant::ErrorVerdictSucceeds), Queued::Broken, "publish") => wire.exit_ok = true,
      | _ => {},
    }
    self.wire = wire;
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
      init => self.wire = Wire::idle(),
      invalidEvent => self.observe(false, false, Queued::Clear),
      unreadableEvidence => self.observe(true, false, Queued::Clear),
      clearQueued => self.observe(true, true, Queued::Clear),
      settledQueued => self.observe(true, true, Queued::RecalculatingOnce),
      blockedQueued => self.observe(true, true, Queued::Blocked),
      pendingQueued => self.observe(true, true, Queued::RecalculatingThroughout),
      errorQueued => self.observe(true, true, Queued::Broken),
    })
  }
}

fn config(action: &str, mutant: Option<Mutant>) -> Config<RunConfig> {
  Config {
    test_name:  format!("merge group {action} {mutant:?}"),
    gen_config: RunConfig {
      spec:        SPEC.into(),
      main:        None,
      init:        None,
      step:        Some(action.into()),
      max_samples: Some(1),
      max_steps:   Some(1),
      seed:        "0x1708".into(),
    },
  }
}

fn replay(action: &str, mutant: Option<Mutant>, seen: Rc<RefCell<Wire>>) -> Result<()> {
  run_test(Cli { mutant, seen, ..Cli::default() }, config(action, mutant))
}

#[test]
fn replays_merge_group_decisions() {
  for action in ACTIONS {
    replay(action, None, Rc::default()).unwrap_or_else(|err| panic!("{action}: {err:#}"));
  }
}

/// The state of a run that read the queued PR and published on the group head.
fn published(status: &str, verdict: &str, reads: u64, read_step: &str, exit_ok: bool) -> Wire {
  Wire {
    outcome: "publish".into(),
    status: status.into(),
    exit_ok,
    posted: true,
    event_valid: true,
    evidence_read: true,
    verdict: verdict.into(),
    reads,
    read_step: read_step.into(),
  }
}

/// Each mutant must change the observed state on its named field and fail the model's `safe`
/// invariant, while the unmutated replay of the same action matches the model.
#[test]
fn rejects_merge_group_mutants() {
  for (action, mutant, changed, expected) in [
    ("invalidEvent", Mutant::RefuseWrites, "status and posted", Wire {
      outcome: "refuse".into(),
      status: "error".into(),
      exit_ok: false,
      posted: true,
      ..Wire::idle()
    }),
    ("unreadableEvidence", Mutant::ErrorSucceeds, "exitOk", Wire {
      outcome: "publishError".into(),
      status: "error".into(),
      posted: true,
      event_valid: true,
      ..Wire::idle()
    }),
    ("blockedQueued", Mutant::BlockedSucceeds, "status", published("success", "failure", 1, "publish", true)),
    ("clearQueued", Mutant::ClearFails, "exitOk", published("success", "success", 1, "publish", false)),
    ("pendingQueued", Mutant::PendingPublished, "status", published("pending", "pending", 4, "fail", false)),
    ("errorQueued", Mutant::ErrorVerdictSucceeds, "exitOk", published("error", "error", 1, "fail", true)),
  ] {
    let clean = Rc::default();
    replay(action, None, Rc::clone(&clean)).unwrap_or_else(|err| panic!("{action} baseline: {err:#}"));
    let seen = Rc::default();
    let err = replay(action, Some(mutant), Rc::clone(&seen)).expect_err("mutant survived");
    let text = err.to_string();
    assert!(
      text.contains("State invariant failed"),
      "{action} mutant {mutant:?} must fail the safe invariant at field {changed}: {err:#}"
    );
    assert_ne!(
      *clean.borrow(),
      expected,
      "{action} mutant {mutant:?} must change field {changed} from the clean state"
    );
    assert_eq!(
      *seen.borrow(),
      expected,
      "{action} mutant {mutant:?} reached {:?}, expected {expected:?} at field {changed}",
      *seen.borrow()
    );
  }
}
