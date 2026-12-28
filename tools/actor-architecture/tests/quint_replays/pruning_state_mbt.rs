// SPDX-License-Identifier: Apache-2.0
//! `pruning_state_contract.qnt` on real pruning states.

use std::collections::BTreeSet;

use anyhow::{bail, Result};
use fraktor_distributed_data_kernel_domain::pruning_state::{
  AddressedNode, PruningInitialized, PruningPerformed, PruningState,
};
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

const SPEC: &str = "../../crates/distributed-data/kernel-domain/specs/interface/pruning_state_contract.qnt";
const MAIN: &str = "pruning_state_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 6] = [
  ("mergeStateTest", 8),
  ("mergeOwnerTest", 3),
  ("mergeSeenTest", 7),
  ("addSeenTest", 6),
  ("obsoleteTest", 4),
  ("sameAddressTest", 6),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Owner {
  address: Int,
  uid:     Int,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Unfinished {
  owner: Owner,
  seen:  BTreeSet<Int>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Pruning {
  Initialized { value: Unfinished },
  Performed { value: Int },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Change {
  was:     Pruning,
  changed: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Created,
  Changed { value: Change },
  IsObsolete { value: bool },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  left:   Pruning,
  right:  Pruning,
  answer: Answer,
}

/// Declared before the uid, the address decides the derived order first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Node {
  address: i64,
  uid:     i64,
}

impl AddressedNode for Node {
  type Address = i64;

  fn address(&self) -> &i64 {
    &self.address
  }
}

const fn initialized(address: i64, uid: i64) -> PruningState<Node> {
  PruningState::Initialized(PruningInitialized::new(Node { address, uid }))
}

fn view(pruning: &PruningState<Node>) -> Pruning {
  match pruning {
    | PruningState::Initialized(unfinished) => {
      let owner = unfinished.owner();
      let seen: BTreeSet<Int> = unfinished.seen().map(|address| Int(*address)).collect();
      assert!(seen.iter().all(|Int(address)| unfinished.is_seen_by(address)), "is_seen_by must agree with seen");
      let owner = Owner { address: Int(owner.address), uid: Int(owner.uid) };
      Pruning::Initialized { value: Unfinished { owner, seen } }
    },
    | PruningState::Performed(performed) => Pruning::Performed { value: Int(performed.obsolete_time()) },
  }
}

struct Prunings {
  left:   PruningState<Node>,
  right:  PruningState<Node>,
  answer: Answer,
  log:    Log<View>,
}

impl Prunings {
  const fn new(log: Log<View>) -> Self {
    Self { left: initialized(1, 1), right: initialized(2, 1), answer: Answer::Created, log }
  }

  fn call(&mut self, step: &dyn StepView) -> Result<Answer> {
    if step.action_taken() == "Init" {
      *self = Self::new(self.log.clone());
      return Ok(Answer::Created);
    }
    let (mine, theirs) = match pick(step, "side")? {
      | Side::Left => (&mut self.left, &self.right),
      | Side::Right => (&mut self.right, &self.left),
    };
    let was = view(mine);
    Ok(match step.action_taken() {
      | "Initialize" => {
        let (Int(address), Int(uid)) = (pick(step, "address")?, pick(step, "uid")?);
        *mine = initialized(address, uid);
        Answer::Created
      },
      | "Perform" => {
        let Int(obsolete_time) = pick(step, "obsoleteTime")?;
        *mine = PruningState::Performed(PruningPerformed::new(obsolete_time));
        Answer::Created
      },
      | "AddSeen" | "MutantOwnerIsSeen" => {
        let Int(address) = pick(step, "address")?;
        let changed = mine.add_seen(address);
        Answer::Changed { value: Change { was, changed } }
      },
      | "Merge"
      | "MutantInitializedWins"
      | "MutantEarlierTimeWins"
      | "MutantHigherAddressWins"
      | "MutantUidDecides"
      | "MutantSeenIsNotJoined" => {
        let changed = mine.merge(theirs.clone());
        Answer::Changed { value: Change { was, changed } }
      },
      | "AskObsolete" | "MutantObsoleteOnlyLater" => {
        let Int(now) = pick(step, "now")?;
        match mine {
          | PruningState::Performed(performed) => Answer::IsObsolete { value: performed.is_obsolete(now) },
          | PruningState::Initialized(_) => bail!("the model asks only a finished pruning"),
        }
      },
      | other => bail!("unknown action `{other}`"),
    })
  }
}

impl ReplayDriver for Prunings {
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
    Ok(View { left: view(&self.left), right: view(&self.right), answer: self.answer.clone() })
  }
}

fn unfinished<const S: usize>(address: i64, uid: i64, seen: [i64; S]) -> Pruning {
  let owner = Owner { address: Int(address), uid: Int(uid) };
  Pruning::Initialized { value: Unfinished { owner, seen: seen.into_iter().map(Int).collect() } }
}

impl State<Prunings> for View {
  fn from_driver(driver: &Prunings) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Prunings {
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
      init:        Some("init".to_string()),
      step:        Some("step".to_string()),
      max_samples: Some(40),
      max_steps:   Some(16),
      seed:        SEED.to_string(),
    },
  }
}

fn replay_run(run: &str, driver: Prunings) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Prunings) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walk_config(), driver),
    | ReplayMode::Live => run_test(driver, walk_config()),
  }
}

/// The state of the crate where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> View {
  let log = Log::default();
  answer_at(replay_run(run, Prunings::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn prunings_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Prunings::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Prunings::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  assert_eq!(
    actions,
    BTreeSet::from(["AddSeen", "AskObsolete", "Init", "Initialize", "Merge", "Perform"]),
    "the walks must take every action"
  );
  for value in [true, false] {
    let answer = Answer::IsObsolete { value };
    assert!(calls.iter().any(|(_, state)| state.answer == answer), "the walks must see {answer:?}");
  }
  for (action, expected) in [("Merge", true), ("Merge", false), ("AddSeen", true), ("AddSeen", false)] {
    let seen = calls.iter().any(|(name, state)| {
      name == action && matches!(&state.answer, Answer::Changed { value } if value.changed == expected)
    });
    assert!(seen, "the walks must see {action} answer {expected}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_finished_pruning_that_starts_again_diverges() {
  let left = departs("mutantInitializedWinsTest", 2, "MutantInitializedWins").left;
  assert_eq!(left, Pruning::Performed { value: Int(100) }, "the finished pruning must stay");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_keeps_the_earlier_time_diverges() {
  let left = departs("mutantEarlierTimeWinsTest", 3, "MutantEarlierTimeWins").left;
  assert_eq!(left, Pruning::Performed { value: Int(100) }, "the later time must stay");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_keeps_the_higher_address_diverges() {
  let left = departs("mutantHigherAddressWinsTest", 1, "MutantHigherAddressWins").left;
  assert_eq!(left, unfinished(1, 1, []), "address 1 must stay the owner");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_the_uid_decides_diverges() {
  let left = departs("mutantUidDecidesTest", 2, "MutantUidDecides").left;
  assert_eq!(left, unfinished(2, 2, []), "uid 2 must stay the owner");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_forgets_who_has_seen_it_diverges() {
  let left = departs("mutantSeenIsNotJoinedTest", 3, "MutantSeenIsNotJoined").left;
  assert_eq!(left, unfinished(2, 1, [3]), "address 3 must be seen");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn an_owner_that_has_seen_its_own_pruning_diverges() {
  let left = departs("mutantOwnerIsSeenTest", 1, "MutantOwnerIsSeen").left;
  assert_eq!(left, unfinished(1, 1, []), "the owner must not be seen");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_pruning_that_is_kept_at_its_obsolete_time_diverges() {
  let answer = departs("mutantObsoleteOnlyLaterTest", 2, "MutantObsoleteOnlyLater").answer;
  assert_eq!(answer, Answer::IsObsolete { value: true }, "it must be obsolete at its time");
}
