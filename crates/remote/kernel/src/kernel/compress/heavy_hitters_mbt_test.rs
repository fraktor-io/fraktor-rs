// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of `specs/boundary/remote_heavy_hitters_boundary.qnt` on a real
//! [`HeavyHitters`] and a real [`CountMinSketch`], and compares what a caller sees after each step.

extern crate std;

use std::{
  cell::RefCell,
  fmt, format, io, mem,
  rc::Rc,
  string::{String, ToString},
};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

use crate::kernel::compress::{CountMinSketch, HeavyHitters};

const SPEC: &str = "specs/boundary/remote_heavy_hitters_boundary.qnt";
const SEED: &str = "0x3491";

/// The part of the state of the spec that a caller sees.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  lowest_weight: i64,
  last_admitted: bool,
  sketch_size: i64,
  last_estimate: i64,
}

struct Runtime {
  hitters: HeavyHitters<i32>,
  sketch: CountMinSketch,
  last_admitted: bool,
  last_estimate: i64,
}

impl Runtime {
  fn new(max: u32) -> Self {
    Self {
      hitters: HeavyHitters::new(max).expect("the model has a valid maximum"),
      sketch: CountMinSketch::new(4, 1024, 0).expect("valid dimensions"),
      last_admitted: false,
      last_estimate: 0,
    }
  }

  fn seen(&self) -> Seen {
    Seen {
      lowest_weight: self.hitters.lowest_hitter_weight(),
      last_admitted: self.last_admitted,
      sketch_size: self.sketch.size(),
      last_estimate: self.last_estimate,
    }
  }
}

/// The first state of a run in which the model and the runtime differ.
#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  /// The number of the state in its run, from 0.
  step: usize,
  action: String,
  model: Seen,
  runtime: Seen,
}

/// One run, compared up to its first divergence.
#[derive(Default)]
struct Replay {
  runtime: Option<Runtime>,
  action: String,
  steps: usize,
  compared: usize,
  divergence: Option<Divergence>,
}

impl Replay {
  fn apply(&mut self, step: &dyn StepView) -> ReplayResult {
    self.action = step.action_taken().to_string();
    if self.action == "Init" {
      assert!(self.runtime.is_none(), "a named run has one trace");
      self.runtime = Some(Runtime::new(pick(step, "maxHitters")?));
      return Ok(());
    }
    self.steps += 1;
    let runtime = self.runtime.as_mut().ok_or_else(|| io::Error::other("the trace has not begun"))?;
    let (key, count): (i32, i64) = (pick(step, "key")?, pick(step, "count")?);
    match self.action.as_str() {
      | "Update" => runtime.last_admitted = runtime.hitters.update(key, count),
      | "SketchAdd" => runtime.last_estimate = runtime.sketch.add_and_estimate(&key, count)?,
      | other => return Err(io::Error::other(format!("unknown action `{other}`")).into()),
    }
    Ok(())
  }

  fn compare(&mut self, model: Seen) {
    let runtime = self.runtime.as_ref().expect("the trace has begun").seen();
    self.compared += 1;
    if self.divergence.is_none() && runtime != model {
      self.divergence = Some(Divergence { step: self.steps, action: mem::take(&mut self.action), model, runtime });
    }
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

struct ReplayedRun(Rc<RefCell<Replay>>);

/// A state of the model, or the replay that compares itself with it.
enum Compared {
  Model(Seen),
  Runtime(Rc<RefCell<Replay>>),
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(model) => model.fmt(f),
      | Self::Runtime(replay) => replay.borrow().divergence.fmt(f),
    }
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    Seen::deserialize(deserializer).map(Self::Model)
  }
}

impl PartialEq for Compared {
  /// Notes the first divergence and lets the replay go on, so that the test can name it.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Runtime(replay)) | (Self::Runtime(replay), Self::Model(model)) => {
        replay.borrow_mut().compare(*model);
        true
      },
      | _ => false,
    }
  }
}

impl State<ReplayedRun> for Compared {
  fn from_driver(driver: &ReplayedRun) -> ReplayResult<Self> {
    Ok(Self::Runtime(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for ReplayedRun {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayedRun {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the run `run` of `steps` steps after its start and returns its first divergence.
fn replay(mode: ReplayMode, run: &str, steps: usize) -> Option<Divergence> {
  let replay = Rc::new(RefCell::new(Replay::default()));
  let driver = ReplayedRun(Rc::clone(&replay));
  let config = TestRunner {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some("remote_heavy_hitters_boundary".to_string()),
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{run} stopped the replay: {error:#}"));
  let replay = replay.take();
  assert_eq!((replay.steps, replay.compared), (steps, steps + 1), "{run}: every state is compared");
  replay.divergence
}

fn follows_each_run(mode: ReplayMode) {
  for (run, steps) in [
    ("evictLowestAndRejectSmallTest", 4),
    ("weightDecreaseBubblesUpTest", 4),
    ("discardZeroWeightTest", 3),
    ("disabledMaxZeroTest", 3),
    ("sketchMonotonicityTest", 2),
  ] {
    assert_eq!(replay(mode, run, steps), None, "{run}");
  }
}

/// Each run breaks one rule of the spec in its last step, and one value shows it there.
fn rejects_each_mutant(mode: ReplayMode) {
  let check = |run: &str, step: usize, action: &str, runtime: Seen, model: Seen| {
    let expected = Divergence { step, action: action.to_string(), model, runtime };
    assert_eq!(replay(mode, run, step), Some(expected), "{run}");
  };
  let empty = Seen { lowest_weight: 0, last_admitted: false, sketch_size: 0, last_estimate: 0 };

  check("mutantAdmitZeroWeightTest", 1, "Update", empty, Seen { last_admitted: true, ..empty });

  let lowered = Seen { lowest_weight: 5, ..empty };
  check("mutantKeepStaleLowestWeightTest", 3, "Update", lowered, Seen { lowest_weight: 10, ..lowered });

  let replaced = Seen { lowest_weight: 15, last_admitted: true, ..empty };
  check("mutantDropHeaviestTest", 3, "Update", replaced, Seen { lowest_weight: 10, ..replaced });

  let counted = Seen { sketch_size: 7, last_estimate: 7, ..empty };
  check("mutantSketchSizeOfOneCallTest", 2, "SketchAdd", counted, Seen { sketch_size: 4, ..counted });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_heavy_hitters_replay() {
  follows_each_run(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_heavy_hitters_rejects_mutants() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn remote_heavy_hitters_replay_from_the_cache() {
  follows_each_run(ReplayMode::Cache);
}

#[test]
fn remote_heavy_hitters_rejects_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}
