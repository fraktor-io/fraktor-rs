// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! Replays `tools/xtask/specs/boundary/shard_inventory_boundary.qnt` on the command
//! `xtask check-inventory --merge-shards`.
//!
//! The driver writes the inventory that a shard leaves in the model, or removes it, and reads the
//! answer from what the command prints and from the inventory that it writes. The real Cargo
//! answers what each shard has to build. A negative control hands over other files than the model
//! says, so that the command answers as one without the rule would.

use std::{
  cell::RefCell,
  collections::{BTreeMap, BTreeSet},
  fs,
  process::Command,
  rc::Rc,
};

use check_domain::merge_group_split::InventoryVerdict;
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
const SEED: &str = "0x2179";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 6] = [
  ("wholePartsJoinTest", 4),
  ("everyNumberOfShardsJoinsTest", 11),
  ("partsOfAnotherNumberTest", 8),
  ("absentInventoryTest", 7),
  ("missingTargetTest", 7),
  ("unplannedTargetTest", 6),
];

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

/// The part of a shard when there are two, for the negative controls.
fn half(shard: u32) -> BTreeSet<Target> {
  if shard == 1 {
    FIRST_HALF.into()
  } else {
    SECOND_HALF.into()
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

/// What the command answers, and the number of shards it was given. The model state also holds the
/// inventories.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Answer {
  shards:  u32,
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
  CountUnseen,
}

type Log = Rc<RefCell<Vec<(String, View)>>>;

struct Replay {
  fault:    Option<Fault>,
  root:     TempDir,
  revision: String,
  /// The inventory of each shard that left one.
  left:     BTreeMap<u32, BTreeSet<Target>>,
  view:     View,
  log:      Log,
}

impl Replay {
  fn new(fault: Option<Fault>, log: &Log) -> Self {
    let root = workspace::workspace();
    repository::commit(root.path(), "first");
    let output = Command::new("git").current_dir(root.path()).args(["rev-parse", "HEAD"]).output().unwrap();
    let revision = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    Self { fault, root, revision, left: BTreeMap::new(), view: Self::waiting(2), log: Rc::clone(log) }
  }

  const fn waiting(shards: u32) -> View {
    View { seen: Answer { shards, verdict: Verdict::Waiting, joined: BTreeSet::new() } }
  }

  fn plan(&mut self, shards: u32) {
    self.left.clear();
    self.view = Self::waiting(shards);
  }

  fn leave(&mut self, shard: u32, listed: Option<BTreeSet<Target>>) {
    match listed {
      | Some(listed) => self.left.insert(shard, listed),
      | None => self.left.remove(&shard),
    };
    self.view = Self::waiting(self.view.seen.shards);
  }

  /// The inventories that the command gets. A fault hides the difference that its rule finds.
  fn handed_over(&self) -> BTreeMap<u32, BTreeSet<Target>> {
    let mut left = self.left.clone();
    for shard in [1, 2] {
      let half = half(shard);
      match (self.fault, left.get_mut(&shard)) {
        | (Some(Fault::AbsentAccepted), None) => {
          left.insert(shard, half);
        },
        | (Some(Fault::LossUnseen), Some(listed)) => listed.extend(half),
        | (Some(Fault::StrangerUnseen), Some(listed)) => listed.retain(|target| half.contains(target)),
        | _ => {},
      }
    }
    left
  }

  fn join(&mut self) {
    let artifacts = tempfile::tempdir().unwrap();
    let joined = artifacts.path().join("cargo-inventory.json");
    for (shard, listed) in self.handed_over() {
      let binaries: Vec<_> = listed.into_iter().map(Target::binary).collect();
      let inventory = json!({"revision": self.revision, "shard": shard, "binaries": binaries});
      let artifact = format!("check-tests-shard-{shard}/cargo-inventory-{shard}.json");
      workspace::write(artifacts.path(), &artifact, &inventory.to_string());
    }
    let shards = self.view.seen.shards;
    let count = if self.fault == Some(Fault::CountUnseen) { 2 } else { shards };
    let output = xtask_cli()
      .current_dir(self.root.path())
      .args(["check-inventory", "--merge-shards"])
      .args([&joined, artifacts.path()])
      .arg(count.to_string())
      .env("CARGO_NET_OFFLINE", "true")
      .output()
      .unwrap();
    let text = String::from_utf8([output.stdout, output.stderr].concat()).unwrap();
    let name = text.split_once("shard inventories: ").and_then(|(_, rest)| rest.split(':').next());
    let verdicts = [
      (InventoryVerdict::Complete, Verdict::Complete),
      (InventoryVerdict::Absent, Verdict::Absent),
      (InventoryVerdict::Unplanned, Verdict::Unplanned),
      (InventoryVerdict::Missing, Verdict::Missing),
    ];
    let mut named = verdicts.into_iter().filter(|(verdict, _)| name == Some(&format!("{verdict:?}")));
    let (_, verdict) = named.next().unwrap_or_else(|| panic!("no verdict: {text}"));
    assert_eq!(output.status.success(), verdict == Verdict::Complete, "{text}");
    assert_eq!(joined.exists(), verdict == Verdict::Complete, "{text}");
    let binaries = if joined.exists() {
      let artifact: Value = serde_json::from_slice(&fs::read(&joined).unwrap()).unwrap();
      artifact["record"]["binaries"].as_array().unwrap().iter().map(Target::of).collect()
    } else {
      BTreeSet::new()
    };
    self.view = View { seen: Answer { shards, verdict, joined: binaries } };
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
      | "Init" => self.plan(2),
      | "Plan" => self.plan(pick(step, "shards")),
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
      max_steps: Some(20),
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
  assert_eq!(log.len(), 8 * 21);
  for verdict in [Verdict::Complete, Verdict::Absent, Verdict::Unplanned, Verdict::Missing] {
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

/// A join that does not read the number of `matrix-plan` waits for a second shard.
#[test]
fn join_of_another_number_of_shards_diverges() {
  assert_eq!(
    divergence("everyNumberOfShardsJoinsTest", Fault::CountUnseen),
    (3, "Join".to_owned(), Verdict::Complete, Verdict::Absent)
  );
}

#[test]
fn accept_target_of_the_other_shard_diverges() {
  assert_eq!(
    divergence("unplannedTargetTest", Fault::StrangerUnseen),
    (3, "Join".to_owned(), Verdict::Unplanned, Verdict::Complete)
  );
}
