// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/deploy_equality_contract.qnt` on two `Deploy`s (#3667). Each step builds the
//! two deployments that the model compared, with the same characters for each number, and compares them.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::deploy::{Deploy, DeploymentSection, DeploymentValue, NumberOfInstances};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "deploy_equality_contract";
const SPEC: &str = "../kernel/specs/interface/deploy_equality_contract.qnt";
const INSTANCES: &str = "nr-of-instances";

#[derive(Debug, Deserialize)]
struct Observed {
  state: Answer,
}

#[derive(Debug, Deserialize)]
struct Answer {
  equal: bool,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("equal", self.state.equal.to_string())]
  }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Spelling {
  Shortest,
  TrailingZero,
  Exponent,
}

#[derive(Debug, Deserialize)]
struct Written {
  tenths: u32,
  spelling: Spelling,
}

impl Written {
  fn characters(&self) -> String {
    let (whole, tenth) = (self.tenths / 10, self.tenths % 10);
    match self.spelling {
      | Spelling::Shortest if tenth == 0 => format!("{whole}"),
      | Spelling::Shortest => format!("{whole}.{tenth}"),
      | Spelling::TrailingZero if tenth == 0 => format!("{whole}.0"),
      | Spelling::TrailingZero => format!("{whole}.{tenth}0"),
      | Spelling::Exponent => format!("{}e-1", self.tenths),
    }
  }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Scalar {
  Number(Written),
  Text(Written),
  Flag(bool),
  Nothing,
}

impl Scalar {
  fn value(&self) -> DeploymentValue {
    match self {
      | Self::Number(written) => DeploymentValue::Number(written.characters()),
      | Self::Text(written) => DeploymentValue::Text(written.characters()),
      | Self::Flag(flag) => DeploymentValue::Boolean(*flag),
      | Self::Nothing => DeploymentValue::Null,
    }
  }
}

#[derive(Debug, Deserialize)]
struct Nested {
  b: Scalar,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Setting {
  NotWritten,
  Single(Scalar),
  ListOf(Vec<Scalar>),
  ObjectOf(Nested),
}

impl Setting {
  fn value(&self) -> Option<DeploymentValue> {
    match self {
      | Self::NotWritten => None,
      | Self::Single(scalar) => Some(scalar.value()),
      | Self::ListOf(items) => Some(DeploymentValue::List(items.iter().map(Scalar::value).collect())),
      | Self::ObjectOf(nested) => {
        Some(DeploymentValue::Object(BTreeMap::from([(String::from("b"), nested.b.value())])))
      },
    }
  }
}

/// A deployment as `DaemonMsgCreateSerializer` reads it: the field holds what its key reads as, and `settings` keeps
/// the characters that the field would not write back.
fn deployment(instances: &Setting, custom: &Setting) -> Deploy {
  let mut section = DeploymentSection::empty();
  if let Some(written) = instances.value() {
    let read = written.as_int().expect("the value is resolved").expect("a number, also in quotes");
    section.nr_of_instances = NumberOfInstances::Value(read).into();
    if !matches!(&written, DeploymentValue::Number(characters) if *characters == read.to_string()) {
      section.settings.insert(String::from(INSTANCES), written);
    }
  }
  section.settings.extend(custom.value().map(|value| (String::from("custom"), value)));
  Deploy { section, ..Deploy::default() }
}

fn pick(step: &dyn StepView, name: &str) -> QuintResult<Setting> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing pick {name}")))?;
  Ok(Setting::deserialize(value.clone())?)
}

struct EqualityDriver {
  trail: Rc<RefCell<Trail>>,
  left: Deploy,
  right: Deploy,
}

impl ReplayDriver for EqualityDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if !self.trail.borrow_mut().begin(step.action_taken()) {
      return Ok(());
    }
    (self.left, self.right) = match step.action_taken() {
      | "init" => (Deploy::default(), Deploy::default()),
      | "compareAny"
      | "compareRespelled"
      | "mutantSpellingCounts"
      | "mutantQuotesDoNotCount"
      | "mutantFieldIsRespelled" => (
        deployment(&pick(step, "leftInstances")?, &pick(step, "leftCustom")?),
        deployment(&pick(step, "rightInstances")?, &pick(step, "rightCustom")?),
      ),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    };
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let equal = self.left == self.right;
    assert_eq!(self.right == self.left, equal, "the answer has no direction: {:?} and {:?}", self.left, self.right);
    Ok(Compared::observed(Observed { state: Answer { equal } }, &self.trail))
  }
}

impl State<EqualityDriver> for Compared<Observed> {
  fn from_driver(driver: &EqualityDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for EqualityDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = EqualityDriver { trail: Rc::clone(&trail), left: Deploy::default(), right: Deploy::default() };
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(40),
      max_steps: Some(5),
      seed: "0x3667".to_string(),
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
  assert!(steps > 40, "the walks compared deployments");
  assert_eq!(differences, Differences::new(), "two deployments are equal when their configurations are");
}

fn rejects_mutants(mode: ReplayMode) {
  for (step, action, model, system) in [
    ("bugStepSpellingCounts", "mutantSpellingCounts", "false", "true"),
    ("bugStepQuotesDoNotCount", "mutantQuotesDoNotCount", "true", "false"),
    ("bugStepFieldIsRespelled", "mutantFieldIsRespelled", "false", "true"),
  ] {
    let (_, differences) = replay(step, mode);
    assert_eq!(differences, differences_after(action, &[("equal", model, system)]), "{step}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_equality_matches_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn deploy_equality_rejects_mutants() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn deploy_equality_matches_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn deploy_equality_rejects_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
