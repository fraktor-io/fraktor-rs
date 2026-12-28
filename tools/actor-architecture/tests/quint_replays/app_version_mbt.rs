// SPDX-License-Identifier: Apache-2.0
//! `app_version_contract.qnt` on real versions.

use std::{cmp::Ordering, collections::BTreeSet};

use anyhow::{anyhow, bail, Result};
use fraktor_cluster_kernel_domain::app_version::{AppVersion, AppVersionError};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::Deserialize;

use crate::divergence::{answer_at, Log};

const SPEC: &str = "../../crates/cluster/kernel-domain/specs/interface/app_version_contract.qnt";
const MAIN: &str = "app_version_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 5] =
  [("refusedTextsTest", 6), ("numbersTest", 5), ("qualifiersTest", 5), ("commitsTest", 6), ("withoutDigitsTest", 5)];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Place {
  Older,
  Same,
  Newer,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Accepted,
  PartsRefused,
  NumberRefused,
  Compared { value: Place },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  left: String,
  right: String,
  answer: Answer,
}

struct Versions {
  view: View,
  log: Log<Answer>,
}

impl Versions {
  fn new(log: Log<Answer>) -> Self {
    Self { view: View { left: "1".to_owned(), right: "1".to_owned(), answer: Answer::NotAsked }, log }
  }
}

fn text(step: &dyn StepView, name: &str) -> Result<String> {
  let value = step.nondet_pick(name).ok_or_else(|| anyhow!("no argument `{name}`"))?;
  Ok(String::deserialize(value.clone())?)
}

fn parse(text: &str) -> Result<Answer> {
  Ok(match AppVersion::parse(text) {
    | Ok(version) => {
      assert_eq!(version.as_str(), text, "a version keeps its text");
      Answer::Accepted
    },
    | Err(AppVersionError::UnsupportedParts) => Answer::PartsRefused,
    | Err(AppVersionError::InvalidNumber) => Answer::NumberRefused,
    | Err(other) => bail!("{text}: {other}"),
  })
}

fn compare(left: &str, right: &str) -> Result<Answer> {
  let value = match AppVersion::parse(left)?.compare(&AppVersion::parse(right)?) {
    | Ordering::Less => Place::Older,
    | Ordering::Equal => Place::Same,
    | Ordering::Greater => Place::Newer,
  };
  Ok(Answer::Compared { value })
}

impl ReplayDriver for Versions {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    self.view = match step.action_taken() {
      | "Init" => Self::new(self.log.clone()).view,
      | "Parse" | "MutantFourPartsAccepted" => {
        let text = text(step, "text")?;
        View { left: text.clone(), right: text.clone(), answer: parse(&text)? }
      },
      | "Compare" | "MutantQualifierIsNewer" | "MutantCommitsAsText" => {
        let (left, right) = (text(step, "left")?, text(step, "right")?);
        let answer = compare(&left, &right)?;
        View { left, right, answer }
      },
      | other => bail!("unknown action `{other}`"),
    };
    self.log.borrow_mut().push((step.action_taken().to_owned(), self.view.answer));
    Ok(())
  }

  fn observe_state(&self) -> Result<View> {
    Ok(self.view.clone())
  }
}

impl State<Versions> for View {
  fn from_driver(driver: &Versions) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Versions {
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
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  }
}

fn walk_config() -> TestRunner<RunConfig> {
  TestRunner {
    test_name: "random walks".to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some("init".to_string()),
      step: Some("step".to_string()),
      max_samples: Some(40),
      max_steps: Some(16),
      seed: SEED.to_string(),
    },
  }
}

fn replay_run(run: &str, driver: Versions) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Versions) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walk_config(), driver),
    | ReplayMode::Live => run_test(driver, walk_config()),
  }
}

/// The answer of the crate where the model breaks its rule in the first call.
fn departs(run: &str, mutant: &str) -> Answer {
  let log = Log::default();
  answer_at(replay_run(run, Versions::new(log.clone())), &log, 1, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn versions_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Versions::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Versions::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  assert_eq!(actions, BTreeSet::from(["Compare", "Init", "Parse"]), "the walks must take every action");
  for answer in [
    Answer::Accepted,
    Answer::PartsRefused,
    Answer::NumberRefused,
    Answer::Compared { value: Place::Older },
    Answer::Compared { value: Place::Same },
    Answer::Compared { value: Place::Newer },
  ] {
    assert!(calls.iter().any(|(_, seen)| *seen == answer), "the walks must see {answer:?}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_milestone_newer_than_its_release_diverges() {
  let answer = departs("mutantQualifierIsNewerTest", "MutantQualifierIsNewer");
  assert_eq!(answer, Answer::Compared { value: Place::Older });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn commits_that_compare_as_text_diverge() {
  let answer = departs("mutantCommitsAsTextTest", "MutantCommitsAsText");
  assert_eq!(answer, Answer::Compared { value: Place::Older });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_version_with_four_parts_diverges() {
  assert_eq!(departs("mutantFourPartsAcceptedTest", "MutantFourPartsAccepted"), Answer::PartsRefused);
}
