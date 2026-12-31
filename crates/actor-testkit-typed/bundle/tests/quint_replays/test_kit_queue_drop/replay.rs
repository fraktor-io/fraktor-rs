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

//! Replays `crates/actor-testkit/bundle/specs/boundary/test_kit_queue_drop_boundary.qnt` on real test
//! kits whose values all panic as they are dropped (#3964).

use std::{cell::RefCell, collections::BTreeSet, io, rc::Rc, time::Duration};

use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::stage::{Kind, Manner, Stage, Taken};
use crate::walks::{Recorder, Walks, SEED};

const SPEC: &str = "../../actor-testkit/bundle/specs/boundary/test_kit_queue_drop_boundary.qnt";
/// So many that the walks ask every owner for every call.
const SAMPLES: usize = 150;
const MUTANT_SAMPLES: usize = 40;
const STEPS: usize = 8;

/// What each owner is asked for in the walks.
const CALLS: [(Kind, &[&str]); 4] = [
  (Kind::Probe, &["AfterItsSystem", "AsTheTestFails", "BeforeItsSystem", "TakesAll", "TakesOne", "arrive", "receive"]),
  (Kind::Inbox, &["AsTheTestFails", "BeforeItsSystem", "TakesAll", "TakesOne", "arrive", "receive"]),
  (Kind::Kit, &["AfterItsSystem", "AsTheTestFails", "BeforeItsSystem", "TakesAll", "TakesOne", "arrive", "receive"]),
  (Kind::Scheduler, &["AsTheTestFails", "BeforeItsSystem", "TakesOne", "arrive", "runDue"]),
];

/// Each mutant, with the fields that differ after it.
const MUTANTS: [(&str, &[&str]); 6] = [
  ("SecondPanicAborts", &["othersRun"]),
  ("PanicAbortsTheFailure", &["othersRun"]),
  ("PanicLeavesTheRest", &["dropped"]),
  ("PanicHidesTheFailure", &["shown"]),
  ("ValuesGoTwice", &["dropped"]),
  ("ReceiveDropsTheValues", &["dropped", "handed"]),
];

/// What the test has seen so far. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  handed: usize,
  dropped: usize,
  shown: usize,
  others_run: bool,
}

/// Another test of the process, which goes on whatever the owner does.
struct OtherTest {
  spec: FraktorSpec,
  probe: RefCell<TestProbe>,
}

impl OtherTest {
  fn start() -> Self {
    let mut spec = FraktorSpec::new("TestKitQueueDropOther");
    let probe = RefCell::new(TestProbe::new(spec.system_mut()));
    Self { spec, probe }
  }

  fn runs(&self) -> bool {
    let mut probe = self.probe.borrow_mut();
    let target = probe.ref_handle();
    target.tell("next", target.no_sender());
    self.spec.system().downgrade().run_until_idle();
    probe.receive_one(Duration::ZERO).is_some_and(|message| message.downcast_ref() == Some(&"next"))
  }
}

/// The calls of the walks, each with the owner it went to.
type Played = Rc<RefCell<BTreeSet<String>>>;

struct TestKits {
  stage: Option<(Kind, Stage)>,
  other: OtherTest,
  played: Played,
}

/// The value that a step picked for `name`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl TestKits {
  /// The stage, once the walk has opened an owner.
  fn play(&mut self, call: &str) -> Result<&mut Stage> {
    let (kind, stage) = self.stage.as_mut().ok_or_else(|| io::Error::other("a walk opens an owner first"))?;
    self.played.borrow_mut().insert(format!("{kind:?} {call}"));
    Ok(stage)
  }

  fn fail(&mut self, taken: Taken) -> Result {
    self.play(&format!("{taken:?}"))?.fail(taken);
    Ok(())
  }

  fn close(&mut self, manner: Manner) -> Result {
    self.play(&format!("{manner:?}"))?.close(manner);
    Ok(())
  }
}

impl ReplayDriver for TestKits {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    match action {
      | "init" => self.stage = None,
      | "open" => {
        let kind = pick(step, "owner")?;
        self.stage = Some((kind, Stage::open(kind)));
      },
      | "arrive" => self.play(action)?.put(),
      | "receive" | "mutantReceiveDropsTheValues" => self.play("receive")?.receive(),
      | "runDue" => self.play(action)?.run_due(),
      | "failCall" => self.fail(pick(step, "taken")?)?,
      | "mutantPanicLeavesTheRest" => self.fail(Taken::TakesAll)?,
      | "mutantPanicHidesTheFailure" => self.fail(Taken::TakesOne)?,
      | "close" => self.close(pick(step, "manner")?)?,
      | "mutantSecondPanicAborts" | "mutantValuesGoTwice" => self.close(Manner::BeforeItsSystem)?,
      | "mutantPanicAbortsTheFailure" => self.close(Manner::AsTheTestFails)?,
      | "rest" => {},
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TestKits {
  type State = Seen;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<TestKits> for Seen {
  fn from_driver(driver: &TestKits) -> Result<Self> {
    let (handed, dropped, shown) =
      driver.stage.as_ref().map_or((0, 0, 0), |(_, stage)| (stage.handed, stage.dropped(), stage.shown));
    Ok(Self { handed, dropped, shown, others_run: driver.other.runs() })
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(mode: ReplayMode, step: &str, samples: usize) -> (Walks, BTreeSet<String>) {
  let played = Played::default();
  let (recorder, walks) =
    Recorder::over(TestKits { stage: None, other: OtherTest::start(), played: Rc::clone(&played) });
  let config = Config {
    test_name: format!("test_kit_queue_drop {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  (walks.finish(outcome), played.take())
}

fn from_env() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_follows_the_model(mode: ReplayMode) {
  let (walks, played) = replay(mode, "step", SAMPLES);
  assert!(walks.divergences.is_empty(), "a test kit differs from the model after {:?}", walks.divergences);
  let every_call: BTreeSet<String> =
    CALLS.iter().flat_map(|(kind, calls)| calls.iter().map(move |call| format!("{kind:?} {call}"))).collect();
  assert_eq!(played, every_call, "the walks ask every owner for every call");
}

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, fields) in MUTANTS {
    let (walks, _) = replay(mode, &format!("mutantStep{mutant}"), MUTANT_SAMPLES);
    let divergence = (format!("mutant{mutant}"), fields.iter().map(ToString::to_string).collect());
    assert_eq!(walks.divergences, [divergence].into(), "only the mutant {mutant} differs, in {fields:?}");
  }
}

#[test]
fn the_test_kits_follow_the_cached_walks() {
  assert_follows_the_model(ReplayMode::Cache);
}

#[test]
fn the_test_kits_reject_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_test_kits_follow_the_spec() {
  assert_follows_the_model(from_env());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_test_kits_reject_each_mutant() {
  assert_rejects_each_mutant(from_env());
}
