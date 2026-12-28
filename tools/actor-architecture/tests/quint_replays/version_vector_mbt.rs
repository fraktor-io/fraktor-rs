// SPDX-License-Identifier: Apache-2.0
//! `version_vector_contract.qnt` on real version vectors.

use std::{
  collections::{BTreeMap, BTreeSet},
  mem::replace,
};

use anyhow::{bail, Result};
use fraktor_distributed_data_kernel_domain::version_vector::{Version, VersionCounter, VersionOrdering, VersionVector};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::Deserialize;

use crate::{
  divergence::{answer_at, Log},
  values::{pick, Int, Side},
};

const SPEC: &str = "../../crates/distributed-data/kernel-domain/specs/interface/version_vector_contract.qnt";
const MAIN: &str = "version_vector_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 7] = [
  ("incrementTest", 4),
  ("compareTest", 8),
  ("branchesTest", 11),
  ("mergeTest", 11),
  ("mergeDisjointTest", 6),
  ("pruneTest", 8),
  ("mergeZeroTest", 25),
];

type Versions = BTreeMap<Int, Int>;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Order {
  After,
  Before,
  Same,
  Concurrent,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Change {
  was:     Versions,
  changed: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Created,
  Changed { value: Change },
  Compared { value: Order },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  left:    Versions,
  right:   Versions,
  counter: Int,
  answer:  Answer,
}

fn view(vector: &VersionVector<i64>) -> Versions {
  let versions: Versions = vector.iter().map(|(node, version)| (Int(*node), Int(version.get()))).collect();
  assert_eq!(vector.len(), versions.len(), "one version for each node");
  for Int(node) in versions.keys() {
    assert!(vector.contains(node), "a vector contains its nodes");
    assert_eq!(vector.version_at(node).map(|version| Int(version.get())), versions.get(&Int(*node)).copied());
  }
  versions
}

fn compare(mine: &VersionVector<i64>, theirs: &VersionVector<i64>) -> Order {
  let order = match mine.compare(theirs) {
    | VersionOrdering::After => Order::After,
    | VersionOrdering::Before => Order::Before,
    | VersionOrdering::Same => Order::Same,
    | VersionOrdering::Concurrent => Order::Concurrent,
  };
  assert_eq!(mine.is_after(theirs), order == Order::After);
  assert_eq!(mine.is_before(theirs), order == Order::Before);
  assert_eq!(mine.is_same(theirs), order == Order::Same);
  assert_eq!(mine.is_concurrent(theirs), order == Order::Concurrent);
  order
}

struct Vectors {
  left:       VersionVector<i64>,
  right:      VersionVector<i64>,
  counter:    VersionCounter,
  /// The last version that the counter handed out. The model names the next one.
  handed_out: i64,
  answer:     Answer,
  log:        Log<View>,
}

impl Vectors {
  fn new(log: Log<View>) -> Self {
    Self {
      left: VersionVector::new(),
      right: VersionVector::new(),
      counter: VersionCounter::new(),
      handed_out: 0,
      answer: Answer::Created,
      log,
    }
  }

  fn take(&mut self) -> Version {
    let version = self.counter.take();
    self.handed_out = version.get();
    version
  }

  /// Runs `call` on the vector of `side`, with the other one. `call` answers whether the vector
  /// changed.
  fn change(
    &mut self,
    side: Side,
    call: impl FnOnce(&mut VersionVector<i64>, &VersionVector<i64>) -> Option<bool>,
  ) -> Answer {
    let (mine, theirs) = match side {
      | Side::Left => (&mut self.left, &self.right),
      | Side::Right => (&mut self.right, &self.left),
    };
    let was = view(mine);
    let changed = call(mine, theirs).unwrap_or_else(|| view(mine) != was);
    Answer::Changed { value: Change { was, changed } }
  }

  fn call(&mut self, step: &dyn StepView) -> Result<Answer> {
    if step.action_taken() == "Init" {
      drop(replace(self, Self::new(self.log.clone())));
      return Ok(Answer::Created);
    }
    let side: Side = pick(step, "side")?;
    Ok(match step.action_taken() {
      | "Create" => {
        let versions: Versions = pick(step, "versions")?;
        self.change(side, |mine, _| {
          *mine = versions.into_iter().map(|(Int(node), Int(version))| (node, Version::new(version))).collect();
          None
        })
      },
      | "Increment" => {
        let Int(node) = pick(step, "node")?;
        let version = self.take();
        self.change(side, |mine, _| {
          mine.increment(node, version);
          None
        })
      },
      | "Adopt" => self.change(side, |mine, theirs| {
        mine.clone_from(theirs);
        None
      }),
      | "Merge" | "MutantZeroIsKept" | "MutantLowerVersionWins" => {
        self.change(side, |mine, theirs| Some(mine.merge(theirs)))
      },
      | "Compare" | "MutantMissingNodeIsSame" => {
        let value = match side {
          | Side::Left => compare(&self.left, &self.right),
          | Side::Right => compare(&self.right, &self.left),
        };
        Answer::Compared { value }
      },
      | "Prune" | "MutantPruneKeepsNode" | "MutantPruneForgetsWrite" => {
        let (Int(removed), Int(into)) = (pick(step, "removed")?, pick(step, "into")?);
        let version = self.take();
        self.change(side, |mine, _| {
          mine.prune(&removed, into, version);
          None
        })
      },
      | "Cleanup" => {
        let Int(removed) = pick(step, "removed")?;
        self.change(side, |mine, _| Some(mine.pruning_cleanup(&removed)))
      },
      | other => bail!("unknown action `{other}`"),
    })
  }
}

impl ReplayDriver for Vectors {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    self.answer = self.call(step)?;
    self.log.borrow_mut().push((step.action_taken().to_owned(), self.observe_state()?));
    Ok(())
  }

  fn observe_state(&self) -> Result<View> {
    Ok(View {
      left:    view(&self.left),
      right:   view(&self.right),
      counter: Int(self.handed_out + 1),
      answer:  self.answer.clone(),
    })
  }
}

impl State<Vectors> for View {
  fn from_driver(driver: &Vectors) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Vectors {
  type State = View;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

fn run_config(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name:  run.to_string(),
    gen_config: TestConfig {
      spec:        SPEC.to_string(),
      main:        Some(MAIN.to_string()),
      test:        run.to_string(),
      max_samples: Some(1),
      seed:        SEED.to_string(),
    },
  }
}

fn walk_config() -> TestRunner<RunConfig> {
  TestRunner {
    test_name:  "random walks".to_string(),
    gen_config: RunConfig {
      spec:        SPEC.to_string(),
      main:        Some(MAIN.to_string()),
      init:        Some("start".to_string()),
      step:        Some("step".to_string()),
      max_samples: Some(40),
      max_steps:   Some(16),
      seed:        SEED.to_string(),
    },
  }
}

fn replay_run(run: &str, driver: Vectors) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Vectors) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walk_config(), driver),
    | ReplayMode::Live => run_test(driver, walk_config()),
  }
}

/// The state of the crate where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> View {
  let log = Log::default();
  answer_at(replay_run(run, Vectors::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn vectors_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Vectors::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Vectors::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  assert_eq!(
    actions,
    BTreeSet::from(["Adopt", "Cleanup", "Compare", "Create", "Increment", "Init", "Merge", "Prune"]),
    "the walks must take every action"
  );
  for order in [Order::After, Order::Before, Order::Same, Order::Concurrent] {
    let answer = Answer::Compared { value: order };
    assert!(calls.iter().any(|(_, state)| state.answer == answer), "the walks must see {order:?}");
  }
  for (action, expected) in [("Merge", true), ("Merge", false), ("Cleanup", true), ("Cleanup", false)] {
    let seen = calls.iter().any(|(name, state)| {
      name == action && matches!(&state.answer, Answer::Changed { value } if value.changed == expected)
    });
    assert!(seen, "the walks must see {action} answer {expected}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_keeps_the_lower_version_diverges() {
  let left = departs("mutantLowerVersionWinsTest", 4, "MutantLowerVersionWins").left;
  assert_eq!(left, Versions::from([(Int(1), Int(2))]), "the merge must keep version 2 of node 1");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_comparison_that_skips_a_missing_node_diverges() {
  let answer = departs("mutantMissingNodeIsSameTest", 2, "MutantMissingNodeIsSame").answer;
  assert_eq!(answer, Answer::Compared { value: Order::After }, "a node that only one vector names counts");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_pruned_vector_that_keeps_the_removed_node_diverges() {
  let left = departs("mutantPruneKeepsNodeTest", 2, "MutantPruneKeepsNode").left;
  assert_eq!(left, Versions::from([(Int(2), Int(2))]), "node 1 must be gone");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_pruned_vector_without_a_new_write_diverges() {
  let left = departs("mutantPruneForgetsWriteTest", 2, "MutantPruneForgetsWrite").left;
  assert_eq!(left, Versions::from([(Int(2), Int(2))]), "node 2 must have written");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_keeps_a_lone_version_of_zero_diverges() {
  let left = departs("mutantZeroIsKeptTest", 3, "MutantZeroIsKept").left;
  assert_eq!(left, Versions::from([(Int(1), Int(0)), (Int(3), Int(-1))]), "version 0 of node 2 must be dropped");
  let left = departs("mutantZeroOutlivesEmptyTest", 2, "MutantZeroIsKept").left;
  assert_eq!(left, Versions::new(), "a merge with an empty vector must drop version 0 of the only node");
}
