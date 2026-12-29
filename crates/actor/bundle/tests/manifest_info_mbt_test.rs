// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays manifest checks on parsed versions and observes the public diagnostic.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::array::from_fn;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;

use fraktor_actor_kernel::kernel::text::version::{ManifestInfo, Version};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "manifest_info_contract";
const SPEC: &str = "../domain/specs/interface/manifest_info_contract.qnt";
const ARTIFACTS: [&str; 4] = ["stream", "actor", "remote", "absent"];
const VERSIONS: [&str; 3] = ["1.9.0", "1.10.0", "1.10.0+10-abababef"];

#[derive(Debug, Clone, Deserialize)]
struct Observed {
  state: Check,
}

#[derive(Debug, Clone, Deserialize)]
struct Check {
  answer: Answer,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  Same,
  Mixed { highest: usize, updates: Vec<usize> },
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    match &self.state.answer {
      | Answer::Same => vec![("highest", "none".to_owned()), ("updates", "[]".to_owned())],
      | Answer::Mixed { highest, updates } => {
        vec![("highest", highest.to_string()), ("updates", format!("{updates:?}"))]
      },
    }
  }
}

fn check(deps: BTreeSet<usize>, ranks: [usize; 3]) -> Answer {
  let dependencies: Vec<_> = deps.into_iter().map(|i| ARTIFACTS[i]).collect();
  let versions =
    from_fn::<_, 3, _>(|i| (ARTIFACTS[i], Version::parse(VERSIONS[ranks[i] - 1]).expect("a parsed version")));
  let Some(message) = ManifestInfo::check_same_version("Pekko", &dependencies, &versions) else {
    return Answer::Same;
  };
  let highest = VERSIONS
    .iter()
    .position(|v| message.starts_with(&format!("You are using version {v} of ")))
    .expect("the reported version is in the manifest")
    + 1;
  let (_, list) = message.split_once(" of the [").expect("the update list starts");
  let (list, _) = list.split_once("] artifacts").expect("the update list ends");
  let updates =
    list.split(", ").map(|name| ARTIFACTS.iter().position(|&a| a == name).expect("a known artifact")).collect();
  Answer::Mixed { highest, updates }
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing pick {name}")))?;
  Ok(T::deserialize(value.clone())?)
}

struct ManifestDriver {
  trail: Rc<RefCell<Trail>>,
  answer: Answer,
}

impl ReplayDriver for ManifestDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.answer = match action {
      | "init" => Answer::Same,
      | "step" | "check" => check(pick(step, "deps")?, [pick(step, "a")?, pick(step, "b")?, pick(step, "c")?]),
      | "mutantUnrelated" => check(BTreeSet::from([0, 1]), [1, 1, 2]),
      | "mutantUpdate" => check(BTreeSet::from([0, 1, 2]), [2, 1, 2]),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    };
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(Compared::observed(Observed { state: Check { answer: self.answer.clone() } }, &self.trail))
  }
}

impl State<ManifestDriver> for Compared<Observed> {
  fn from_driver(driver: &ManifestDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for ManifestDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = ManifestDriver { trail: Rc::clone(&trail), answer: Answer::Same };
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(40),
      max_steps: Some(5),
      seed: "0x3571".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn follows_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert!(steps > 40, "the walks checked manifests");
  assert_eq!(differences, Differences::new(), "the reported maximum and update list match");
}

fn rejects_mutants(mode: ReplayMode) {
  let (_, unrelated) = replay("mutantUnrelated", mode);
  assert_eq!(unrelated, differences_after("mutantUnrelated", &[("highest", "2", "none"), ("updates", "[0, 1]", "[]")]));
  let (_, tied) = replay("mutantUpdate", mode);
  assert_eq!(tied, differences_after("mutantUpdate", &[("updates", "[1, 2]", "[1]")]));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn manifest_info_matches_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn manifest_info_rejects_mutants() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn manifest_info_matches_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn manifest_info_rejects_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
