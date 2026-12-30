// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `dns_id_generator_contract.qnt` on a real `RandomIdGenerator` with the default policy.
//!
//! The generator takes its seeds from the operating system, so the replay makes generators until one has the
//! seeds of the walk. That settles the first two ids, and every later one is the generator's own answer. The
//! unit tests of the generator compare the ids of fixed seeds with those of Pekko.
//!
//! The model counts modulo 16. Sixteen divides every wrap-around of the generator, so its ids and those of
//! the model are the same modulo 16. The negative controls are three broken models that the generator has to
//! leave.

use std::cell::RefCell;
use std::collections::{BTreeSet, VecDeque};
use std::io;
use std::rc::Rc;

use fraktor_actor_adaptor_std::id::RandomIdGenerator;
use fraktor_actor_port::id::{IdGenerationError, IdGenerator, IdGeneratorPolicy};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

const SPEC: &str = "specs/interface/dns_id_generator_contract.qnt";
const MODEL: &str = "dns_id_generator_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (60, 25);
const MODULUS: i16 = 16;
/// The seeds that the broken models start from.
const BROKEN_SEEDS: (i64, i64) = (1, 2);

/// More tries than any walk needs: one generator of 256 has the seeds of a walk.
const TRIES: usize = 100_000;

/// A generator, and the ids that it gave when its seeds were looked at.
struct Seeded {
  generator: RandomIdGenerator,
  looked_at: VecDeque<i16>,
}

impl Seeded {
  /// Makes generators until one has these seeds, modulo 16. Its first id is the index, and its second id is
  /// the index less the increment.
  fn with_seeds((index, increment): (i64, i64)) -> Self {
    let expected = [index, index - increment].map(|id| id.rem_euclid(MODULUS.into()));
    (0..TRIES)
      .find_map(|_| {
        let generator =
          RandomIdGenerator::new(IdGeneratorPolicy::EnhancedDoubleHashRandom).expect("the system gives seeds");
        let first = [(); 2].map(|()| generator.next_id().expect("an id"));
        let seen = first.map(|id| i64::from(id.rem_euclid(MODULUS)));
        (seen == expected).then(|| Self { generator, looked_at: first.into() })
      })
      .expect("one generator of 256 has the seeds of the walk")
  }

  fn next_id(&mut self) -> Result<i16, IdGenerationError> {
    self.looked_at.pop_front().map_or_else(|| self.generator.next_id(), Ok)
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Draw {
  NothingDrawn,
  Drawn(i16),
}

/// The part of the `State` of the model that a generator shows.
#[derive(Clone, Copy, Debug, Deserialize)]
struct Shown {
  drawn: Draw,
}

/// Where a replay left the model: the action, the id of the model, and the one of the generator.
type Differences = BTreeSet<(String, Draw, Draw)>;

/// The actions that a replay took, and where it left the model.
#[derive(Debug, Default)]
struct Log {
  actions: Vec<String>,
  differences: Differences,
}

#[derive(Debug, Deserialize)]
struct Observed {
  state: Shown,
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
}

impl PartialEq for Observed {
  /// Notes each difference in the log of the driver, and lets the replay go on.
  fn eq(&self, other: &Self) -> bool {
    let (log, model, generator) = match (&self.log, &other.log) {
      | (Some(log), None) => (log, other.state.drawn, self.state.drawn),
      | (None, Some(log)) => (log, self.state.drawn, other.state.drawn),
      | _ => panic!("a state of the model is compared with one of the generator"),
    };
    if model != generator {
      let mut log = log.borrow_mut();
      let action = log.actions.last().cloned().unwrap_or_default();
      log.differences.insert((action, model, generator));
    }
    true
  }
}

struct GeneratorDriver {
  generator: Seeded,
  drawn: Draw,
  log: Rc<RefCell<Log>>,
}

impl GeneratorDriver {
  fn seed(&mut self, seeds: (i64, i64)) {
    self.generator = Seeded::with_seeds(seeds);
    self.drawn = Draw::NothingDrawn;
  }

  fn draw(&mut self, times: usize) -> ReplayResult {
    for _ in 0..times {
      self.drawn = Draw::Drawn(self.generator.next_id()?.rem_euclid(MODULUS));
    }
    Ok(())
  }
}

fn pick(step: &dyn StepView, name: &str) -> ReplayResult<i64> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(i64::deserialize(picked.clone())?)
}

impl ReplayDriver for GeneratorDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    self.log.borrow_mut().actions.push(action.to_owned());
    let draws = match action {
      | "init" => {
        self.seed((pick(step, "index")?, pick(step, "increment")?));
        return Ok(());
      },
      // `step` of the model is `draw` alone, so its walks name no other action.
      | "step" => return self.draw(1),
      | "mutantIncrementChangesFirst" => 2,
      | "mutantCounterIsLeftOut" => 3,
      | "mutantDrawsAfterMove" => 1,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    self.seed(BROKEN_SEEDS);
    self.draw(draws)
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl State<GeneratorDriver> for Observed {
  fn from_driver(driver: &GeneratorDriver) -> ReplayResult<Self> {
    Ok(Self { state: Shown { drawn: driver.drawn }, log: Some(Rc::clone(&driver.log)) })
  }
}

impl Driver for GeneratorDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`, and returns where the generator leaves the model.
fn replay(step: &str, (samples, steps): (usize, usize), mode: ReplayMode) -> Differences {
  let log = Rc::<RefCell<Log>>::default();
  let driver =
    GeneratorDriver { generator: Seeded::with_seeds((0, 0)), drawn: Draw::NothingDrawn, log: Rc::clone(&log) };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x35".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let Log { actions, differences } = log.take();
  assert_eq!(actions.len(), samples * (steps + 1), "{step}: every step of every walk is replayed");
  differences
}

fn assert_matches_the_model(mode: ReplayMode) {
  assert_eq!(replay("step", WALKS, mode), Differences::new(), "the generator left the model");
}

/// The generator leaves each broken model at its own step, with exactly this id.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  for (step, model, generator) in
    [("mutantIncrementChangesFirst", 0, 15), ("mutantCounterIsLeftOut", 13, 14), ("mutantDrawsAfterMove", 15, 1)]
  {
    let expected = Differences::from([(step.to_owned(), Draw::Drawn(model), Draw::Drawn(generator))]);
    assert_eq!(replay(step, (1, 1), mode), expected, "{step}: the action and both ids");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dns_id_generator_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dns_id_generator_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn dns_id_generator_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn dns_id_generator_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
