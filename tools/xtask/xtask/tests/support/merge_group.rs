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
const ACTIONS: [&str; 6] =
  ["invalidEvent", "unreadableEvidence", "clearQueued", "settledQueued", "blockedQueued", "pendingQueued"];
const CLEAR: &str = "refs/heads/gh-readonly-queue/main/pr-1-";

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Wire {
  outcome:       String,
  status:        String,
  exit_ok:       bool,
  posted:        bool,
  event_valid:   bool,
  evidence_read: bool,
  blocked:       bool,
  still_pending: bool,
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
      blocked:       false,
      still_pending: false,
    }
  }
}

/// How the queued PR's mergeability reads across the run's bounded re-reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mergeability {
  Settled,
  RecalculatingOnce,
  RecalculatingThroughout,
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
  /// GraphQL error; `blocked` opens a review thread on that PR; `mergeability` keeps GitHub
  /// recalculating the PR's mergeability for the first read or for every read.
  fn observe(&mut self, event_valid: bool, evidence_read: bool, blocked: bool, mergeability: Mergeability) {
    let r = Run::new(1);
    if event_valid && evidence_read {
      let mut body = graph(1);
      if blocked {
        block(&mut body, 1);
      }
      let mut recalculating = body.clone();
      recalculating["data"]["repository"]["p1"]["mergeable"] = json!("UNKNOWN");
      match mergeability {
        | Mergeability::Settled => r.set("graph-default", body),
        | Mergeability::RecalculatingOnce => {
          r.set("graph0", recalculating);
          r.set("graph-default", body);
        },
        | Mergeability::RecalculatingThroughout => r.set("graph-default", recalculating),
      }
    } else if event_valid {
      r.set("graph-default", json!({"errors": [{"message": "partial response"}]}));
    }
    let event = if event_valid { event() } else { json!({}) };
    let code = r.exit_code_of("merge-group", "merge_group", event);
    let log = r.log("post");
    let line = log.lines().last();
    let status = line.map_or_else(|| "none".to_owned(), |line| field(line, "state="));
    let outcome = match line {
      | None => "refuse",
      | Some(_) if status == "error" => "publishError",
      | Some(_) => "publish",
    };
    let mut wire = Wire {
      outcome: outcome.into(),
      status,
      exit_ok: code == 0,
      posted: line.is_some(),
      event_valid,
      evidence_read: evidence_read && mergeability != Mergeability::RecalculatingThroughout,
      blocked,
      still_pending: mergeability == Mergeability::RecalculatingThroughout,
    };
    match (self.mutant, outcome, blocked) {
      | (Some(Mutant::RefuseWrites), "refuse", _) => {
        wire.status = "error".into();
        wire.posted = true;
      },
      | (Some(Mutant::ErrorSucceeds), "publishError", _) => wire.exit_ok = true,
      | (Some(Mutant::BlockedSucceeds), "publish", true) => wire.status = "success".into(),
      | (Some(Mutant::ClearFails), "publish", false) => wire.exit_ok = false,
      | (Some(Mutant::PendingPublished), "publishError", _) if wire.still_pending => {
        wire.status = "pending".into();
        wire.exit_ok = true;
      },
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
      invalidEvent => self.observe(false, false, false, Mergeability::Settled),
      unreadableEvidence => self.observe(true, false, false, Mergeability::Settled),
      clearQueued => self.observe(true, true, false, Mergeability::Settled),
      settledQueued => self.observe(true, true, false, Mergeability::RecalculatingOnce),
      blockedQueued => self.observe(true, true, true, Mergeability::Settled),
      pendingQueued => self.observe(true, true, false, Mergeability::RecalculatingThroughout),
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
    replay(action, None, Rc::default()).unwrap_or_else(|err| panic!("{action}: {err}"));
  }
}

fn wire(
  outcome: &str,
  status: &str,
  exit_ok: bool,
  posted: bool,
  event_valid: bool,
  evidence_read: bool,
  blocked: bool,
) -> Wire {
  Wire {
    outcome: outcome.into(),
    status: status.into(),
    exit_ok,
    posted,
    event_valid,
    evidence_read,
    blocked,
    still_pending: false,
  }
}

/// Each mutant must change the observed state on its named field and fail the model's `safe`
/// invariant, while the unmutated replay of the same action matches the model.
#[test]
fn rejects_merge_group_mutants() {
  for (action, mutant, changed, expected) in [
    (
      "invalidEvent",
      Mutant::RefuseWrites,
      "status and posted",
      wire("refuse", "error", false, true, false, false, false),
    ),
    (
      "unreadableEvidence",
      Mutant::ErrorSucceeds,
      "exitOk",
      wire("publishError", "error", true, true, true, false, false),
    ),
    ("blockedQueued", Mutant::BlockedSucceeds, "status", wire("publish", "success", true, true, true, true, true)),
    ("clearQueued", Mutant::ClearFails, "exitOk", wire("publish", "success", false, true, true, true, false)),
    ("pendingQueued", Mutant::PendingPublished, "status and exitOk", Wire {
      still_pending: true,
      ..wire("publishError", "pending", true, true, true, false, false)
    }),
  ] {
    let clean = Rc::default();
    replay(action, None, Rc::clone(&clean)).unwrap_or_else(|err| panic!("{action} baseline: {err}"));
    let seen = Rc::default();
    let err = replay(action, Some(mutant), Rc::clone(&seen)).expect_err("mutant survived");
    let text = err.to_string();
    assert!(
      text.contains("State invariant failed"),
      "{action} mutant {mutant:?} must fail the safe invariant at field {changed}: {text}"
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
