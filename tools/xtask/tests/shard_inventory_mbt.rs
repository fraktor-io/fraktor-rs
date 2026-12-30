// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! Replays `tools/xtask/specs/boundary/shard_inventory_boundary.qnt` on the command
//! `xtask check-inventory --merge-shards`.
//!
//! The driver writes the inventory that a shard leaves in the model, or removes it, and reads the
//! answer from what the command prints and from the inventory that it writes. The real Cargo
//! answers what each shard has to build. A negative control hands over other files than the model
//! says, so that the command answers as one without the rule would.

use std::{cell::RefCell, collections::BTreeSet, fs, path::PathBuf, process::Command, rc::Rc};

use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use serde_json::{json, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

#[path = "merge_group_split/repository.rs"]
mod repository;
#[path = "merge_group_split/workspace.rs"]
mod workspace;

const SPEC: &str = "specs/boundary/shard_inventory_boundary.qnt";
const MAIN: &str = "shard_inventory_boundary";
const SEED: &str = "0x2177";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 4] =
  [("wholeHalvesJoinTest", 4), ("absentInventoryTest", 7), ("missingTargetTest", 7), ("unplannedTargetTest", 6)];

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
enum Target {
  PlainUnit,
  WideUnit,
  WideFirst,
  HeldOnly,
  HeldIntegration,
  PlainFirst,
  PlainIntegration,
}

const FIRST_HALF: [Target; 3] = [Target::PlainUnit, Target::WideUnit, Target::WideFirst];
const SECOND_HALF: [Target; 4] =
  [Target::HeldOnly, Target::HeldIntegration, Target::PlainFirst, Target::PlainIntegration];

impl Target {
  /// Package, kind and name.
  fn names(self) -> [&'static str; 3] {
    match self {
      | Self::PlainUnit => ["plain", "lib", "plain"],
      | Self::WideUnit => ["wide", "lib", "wide"],
      | Self::WideFirst => ["wide", "test", "c_first"],
      | Self::HeldOnly => ["held", "test", "a_only"],
      | Self::HeldIntegration => ["held", "test", "integration"],
      | Self::PlainFirst => ["plain", "test", "b_first"],
      | Self::PlainIntegration => ["plain", "test", "integration"],
    }
  }

  fn binary(self) -> Value {
    let [package, kind, target] = self.names();
    json!({
      "package": package, "manifest": format!("{package}/Cargo.toml"), "target": target, "kinds": [kind],
      "listed": true, "mode": "normal", "compiled": ["t"], "ignored": [], "selected": ["t"]
    })
  }

  fn of(binary: &Value) -> Self {
    let names = [&binary["package"], &binary["kinds"][0], &binary["target"]];
    let mut targets = FIRST_HALF.into_iter().chain(SECOND_HALF);
    targets.find(|target| names == target.names()).unwrap_or_else(|| panic!("unknown executable {binary}"))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Shard {
  Shard1,
  Shard2,
}

impl Shard {
  fn number(self) -> u32 {
    match self {
      | Self::Shard1 => 1,
      | Self::Shard2 => 2,
    }
  }

  fn half(self) -> BTreeSet<Target> {
    match self {
      | Self::Shard1 => FIRST_HALF.into(),
      | Self::Shard2 => SECOND_HALF.into(),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Verdict {
  Waiting,
  Complete,
  Absent,
  Unplanned,
  Missing,
}

/// What the command answers. The model state also holds what it was given.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Answer {
  verdict: Verdict,
  joined:  BTreeSet<Target>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct View {
  seen: Answer,
}

/// A rule that the command under test does not have.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
  AbsentAccepted,
  LossUnseen,
  StrangerUnseen,
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault:     Option<Fault>,
  root:      TempDir,
  artifacts: TempDir,
  view:      View,
  log:       Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let root = workspace::workspace();
    repository::commit(root.path(), "first");
    let view = Self::waiting();
    Self { fault, root, artifacts: tempfile::tempdir().unwrap(), view, log: Rc::clone(log) }
  }

  fn waiting() -> View {
    View { seen: Answer { verdict: Verdict::Waiting, joined: BTreeSet::new() } }
  }

  fn inventory(&self, shard: Shard) -> PathBuf {
    self.artifacts.path().join(format!("cargo-inventory-{}.json", shard.number()))
  }

  fn revision(&self) -> String {
    let output = Command::new("git").current_dir(self.root.path()).args(["rev-parse", "HEAD"]).output().unwrap();
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
  }

  fn leave(&mut self, shard: Shard, listed: Option<BTreeSet<Target>>) {
    let half = shard.half();
    let listed = match (self.fault, listed) {
      | (Some(Fault::AbsentAccepted), None) => Some(half),
      | (Some(Fault::LossUnseen), Some(listed)) => Some(listed.union(&half).copied().collect()),
      | (Some(Fault::StrangerUnseen), Some(listed)) => Some(listed.intersection(&half).copied().collect()),
      | (_, listed) => listed,
    };
    let path = self.inventory(shard);
    match listed {
      | Some(listed) => {
        let binaries: Vec<_> = listed.into_iter().map(Target::binary).collect();
        let inventory = json!({"revision": self.revision(), "shard": shard.number(), "binaries": binaries});
        fs::write(path, inventory.to_string()).unwrap();
      },
      | None if path.exists() => fs::remove_file(path).unwrap(),
      | None => {},
    }
    self.view = Self::waiting();
  }

  fn join(&mut self) {
    let joined = self.artifacts.path().join("cargo-inventory.json");
    if joined.exists() {
      fs::remove_file(&joined).unwrap();
    }
    let output = xtask_cli()
      .current_dir(self.root.path())
      .args(["check-inventory", "--merge-shards"])
      .args([&joined, &self.inventory(Shard::Shard1), &self.inventory(Shard::Shard2)])
      .env("CARGO_NET_OFFLINE", "true")
      .output()
      .unwrap();
    let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    let name = text.split_once("shard inventories: ").and_then(|(_, rest)| rest.split(':').next());
    let verdict = match name {
      | Some("Complete") => Verdict::Complete,
      | Some("Absent") => Verdict::Absent,
      | Some("Unplanned") => Verdict::Unplanned,
      | Some("Missing") => Verdict::Missing,
      | _ => panic!("no verdict: {text}"),
    };
    assert_eq!(output.status.success(), verdict == Verdict::Complete, "{text}");
    assert_eq!(joined.exists(), verdict == Verdict::Complete, "{text}");
    let binaries = if joined.exists() {
      let artifact: Value = serde_json::from_slice(&fs::read(&joined).unwrap()).unwrap();
      artifact["record"]["binaries"].as_array().unwrap().iter().map(Target::of).collect()
    } else {
      BTreeSet::new()
    };
    self.view = View { seen: Answer { verdict, joined: binaries } };
  }
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  let value = step.nondet_picks.get(name).cloned();
  let value = value.unwrap_or_else(|| panic!("{}: no argument `{name}`", step.action_taken));
  T::deserialize(value).unwrap_or_else(|err| panic!("{}: {name}: {err}", step.action_taken))
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.view.clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn config() -> quint_connect::Config {
    quint_connect::Config { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    match step.action_taken.as_str() {
      | "Init" => [Shard::Shard1, Shard::Shard2].into_iter().for_each(|shard| self.leave(shard, None)),
      | "Leave" => self.leave(pick(step, "shard"), Some(pick(step, "listed"))),
      | "LeaveNothing" => self.leave(pick(step, "shard"), None),
      | "Join" => self.join(),
      | other => panic!("unknown action `{other}`"),
    }
    self.log.borrow_mut().push((step.action_taken.clone(), self.view.clone()));
    Ok(())
  }
}

/// Replays one named run, or random walks for `init`.
fn replay(name: &str, fault: Option<Fault>) -> (Result<()>, Vec<(String, View)>) {
  let log = Log::default();
  let driver = Replay::new(fault, &log);
  let test_name = format!("{MAIN} {name} {fault:?}");
  let (spec, main, seed) = (SPEC.to_owned(), Some(MAIN.to_owned()), SEED.to_owned());
  let result = if name == "init" {
    let gen_config = RunConfig {
      spec,
      main,
      init: Some("init".into()),
      step: Some("step".into()),
      max_samples: Some(8),
      max_steps: Some(12),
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
/// the command.
fn divergence(run: &str, fault: Fault) -> (usize, String, Verdict, Verdict) {
  let (clean, wanted) = replay(run, None);
  clean.unwrap_or_else(|err| panic!("{run} must pass without a fault: {err:#}"));
  let (result, log) = replay(run, Some(fault));
  let error = result.expect_err("a command without the rule must not match the model");
  assert!(error.to_string().contains("State invariant failed"), "{fault:?} on {run}: {error:#}");
  let step = log.len() - 1;
  (step, log[step].0.clone(), wanted[step].1.seen.verdict, log[step].1.seen.verdict)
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
  assert_eq!(log.len(), 8 * 13);
  for verdict in [Verdict::Absent, Verdict::Unplanned, Verdict::Missing] {
    assert!(log.iter().any(|(_, view)| view.seen.verdict == verdict), "the walks never reach {verdict:?}");
  }
}

#[test]
fn accept_absent_inventory_diverges() {
  assert_eq!(
    divergence("absentInventoryTest", Fault::AbsentAccepted),
    (1, "Join".to_owned(), Verdict::Absent, Verdict::Complete)
  );
}

#[test]
fn accept_lost_target_diverges() {
  assert_eq!(
    divergence("missingTargetTest", Fault::LossUnseen),
    (3, "Join".to_owned(), Verdict::Missing, Verdict::Complete)
  );
}

#[test]
fn accept_target_of_the_other_shard_diverges() {
  assert_eq!(
    divergence("unplannedTargetTest", Fault::StrangerUnseen),
    (3, "Join".to_owned(), Verdict::Unplanned, Verdict::Complete)
  );
}
