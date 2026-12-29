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

//! Replay both expectations through a public TestProbe and compare each verdict.

mod support {
  mod replay_trail;

  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "specs/interface/message_match_contract.qnt";
const SAMPLES: usize = 8;
const STEPS: usize = 3;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  any_matched: bool,
  all_matched: bool,
}

impl Fields for Observation {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("anyMatched", self.any_matched.to_string()), ("allMatched", self.all_matched.to_string())]
  }
}

struct MatchDriver {
  probe: TestProbe,
  system: ActorSystem,
  trail: Rc<RefCell<Trail>>,
  last: Option<Observation>,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing pick {name}")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl MatchDriver {
  fn send(&self, text: &str) -> Result {
    let message = match text {
      | "a" => "a",
      | "b" => "b",
      | _ => return Err(io::Error::other(format!("unknown message {text}")).into()),
    };
    self.probe.ref_handle().tell(message, self.system.dead_letters());
    Ok(())
  }

  fn check(&mut self, expected: Vec<String>, single: String, received: Vec<String>) -> Result {
    let candidates: Vec<_> = expected.iter().map(String::as_str).collect();
    self.send(&single)?;
    let any_matched = match catch_unwind(AssertUnwindSafe(|| self.probe.expect_msg_any_of(&candidates))) {
      | Ok(message) => {
        assert_eq!(message, *single.as_str());
        true
      },
      | Err(err) => {
        assert_eq!(*err.downcast::<String>().expect("probe assertion text"), format!("found unexpected {single:?}"));
        false
      },
    };
    for value in &received {
      self.send(value)?;
    }
    let all_matched = match catch_unwind(AssertUnwindSafe(|| self.probe.expect_msg_all_of(&candidates))) {
      | Ok(messages) => {
        assert_eq!(messages.len(), received.len());
        for (message, value) in messages.iter().zip(&received) {
          assert_eq!(*message, *value.as_str());
        }
        true
      },
      | Err(err) => {
        let text = *err.downcast::<String>().expect("probe assertion text");
        assert!(text.starts_with("not found [") || text.starts_with("found unexpected ["), "{text}");
        false
      },
    };
    self.last = Some(Observation { any_matched, all_matched });
    Ok(())
  }
}

impl ReplayDriver for MatchDriver {
  type State = Compared<Observation>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], ..ReplayConfig::default() }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.check(Vec::new(), String::from("a"), Vec::new()),
      | "step" | "mutantAny" | "mutantMissing" | "mutantUnexpected" => {
        self.check(pick(step, "wants")?, pick(step, "message")?, pick(step, "arrivals")?)
      },
      | _ => Err(io::Error::other(format!("unknown matching action {action}")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    let state = self.last.ok_or_else(|| io::Error::other("no matching observation"))?;
    Ok(Compared::observed(state, &self.trail))
  }
}

impl State<MatchDriver> for Compared<Observation> {
  fn from_driver(driver: &MatchDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for MatchDriver {
  type State = Compared<Observation>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> Differences {
  let trail = Rc::<RefCell<Trail>>::default();
  let mut system = ActorSystem::new("MessageMatchMbt", Arc::new(ChannelBoundary::new()));
  let driver = MatchDriver { probe: TestProbe::new(&mut system), system, trail: Rc::clone(&trail), last: None };
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("message_match_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: "0x3653".to_owned(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, SAMPLES * (STEPS + 1), "{step}: every trace step must run");
  differences
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (step, field) in
    [("mutantAny", "anyMatched"), ("mutantMissing", "allMatched"), ("mutantUnexpected", "allMatched")]
  {
    let differences = replay(step, mode);
    assert_eq!(differences, differences_after(step, &[(field, "true", "false")]), "{step}: wrong {field}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn probe_matches_message_contract() {
  let mode = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE");
  let differences = replay("step", mode);
  assert_eq!(differences, Differences::new());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn probe_rejects_incomplete_matching_rules() {
  assert_rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn probe_matches_cached_walks() {
  assert_eq!(replay("step", ReplayMode::Cache), Differences::new());
}

#[test]
fn probe_rejects_cached_mutants() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
