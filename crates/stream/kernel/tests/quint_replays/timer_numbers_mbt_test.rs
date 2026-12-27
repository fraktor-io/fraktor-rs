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

//! Replays `specs/impl/timer_numbers_impl.qnt` over [`TimerNumbers`] and over the timers of a real `GroupByStage`.

use std::{
  collections::{BTreeMap, BTreeSet},
  time::Duration,
};

use fraktor_stream_kernel_domain::substream::TimerNumbers;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
  },
  substream_consumer::Consumer,
  substream_probe::{Item, Stage, SubstreamProbe},
};

const SPEC: &str = "specs/impl/timer_numbers_impl.qnt";
const CACHE: &str = "timer_numbers_impl";
const KEYS: [u8; 3] = [0, 1, 2];

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("theLastFreeNumberComesFirstTest", 8),
  ("aKeyReplacesItsOwnTimerTest", 5),
  ("aTimeoutGivesTheNumberBackTest", 8),
  ("roundsDoNotGrowTheNumbersTest", 8),
];

const MUTANTS: &[(&str, &str)] = &[
  // The number that was given back is not there for the next key.
  (
    "mutantReleaseDoesNothingTest",
    "step 3 Book.booked: expected {\"0\":-1,\"1\":1,\"2\":-1}, got {\"0\":-1,\"1\":0,\"2\":-1}",
  ),
  // Two keys share a number.
  (
    "mutantBookKeepsTheFreeNumberTest",
    "step 4 Book.booked: expected {\"0\":0,\"1\":0,\"2\":-1}, got {\"0\":0,\"1\":1,\"2\":-1}",
  ),
  (
    "mutantReplaceTakesANewNumberTest",
    "step 2 Replace.booked: expected {\"0\":1,\"1\":-1,\"2\":-1}, got {\"0\":0,\"1\":-1,\"2\":-1}",
  ),
];

/// What the spec says about the numbers.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  /// The number of each key, or -1.
  booked: BTreeMap<u8, i64>,
  seen: Seen,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  /// The numbers whose timer is active.
  active: BTreeSet<u32>,
}

/// The allocator, and a `groupBy` stage that has the same keys.
///
/// The stage makes its own numbers, so its active timers show whether it books and gives back as the spec says.
struct Timers {
  numbers: TimerNumbers,
  booked: BTreeMap<u8, u32>,
  stage: SubstreamProbe,
}

impl Default for Timers {
  fn default() -> Self {
    let stage = SubstreamProbe::new(Stage::GroupBy { recreation: true });
    Self { numbers: TimerNumbers::new(), booked: BTreeMap::new(), stage }
  }
}

impl Timers {
  /// Opens a substream of `key`, which books its timer or replaces the one that it has.
  fn open(&mut self, key: u8) -> Consumer {
    self.stage.push_open(Item::Key(key))
  }

  /// Opens a substream of `key` and drops it unused. Its timer stays booked, and the stage has room for other keys.
  fn open_unused(&mut self, key: u8) {
    let handle = self.open(key);
    self.stage.cancel(&handle);
  }

  fn book(&mut self, key: u8) {
    let number = self.numbers.book(self.booked.get(&key).copied()).expect("a number");
    self.booked.insert(key, number);
    self.open_unused(key);
  }

  fn release(&mut self, key: u8) {
    let number = self.booked.remove(&key).expect("a booked key");
    self.numbers.release(number);
  }

  /// The first pull of a substream cancels the timer of its key.
  fn cancel(&mut self, key: u8) {
    self.release(key);
    let handle = self.open(key);
    self.stage.pull(&handle);
    self.stage.cancel(&handle);
  }

  /// Every key books its timer again, `key` a moment before the others, so that its timer is the first to fire.
  fn time_out(&mut self, key: u8) {
    let booked: Vec<_> = self.booked.keys().copied().collect();
    booked.iter().for_each(|&booked| self.open_unused(booked));
    self.stage.advance(Duration::from_millis(1));
    booked.iter().filter(|&&other| other != key).for_each(|&other| self.open_unused(other));
    self.release(key);
    self.stage.time_out();
  }
}

impl ReplayDriver for Timers {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::default(),
      | "Book" | "Replace" => self.book(pick(step, "key")),
      | "Cancel" => self.cancel(pick(step, "key")),
      | "TimeOut" => self.time_out(pick(step, "key")),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let booked = KEYS.map(|key| (key, self.booked.get(&key).map_or(-1, |number| i64::from(*number))));
    let active = self.stage.booked_numbers().into_iter().collect();
    Ok(Observation { booked: booked.into(), seen: Seen { active } })
  }
}

impl Driver for Timers {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Timers> for Observation {
  fn from_driver(driver: &Timers) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn timer_numbers_replays_all_runs() {
  replay_mbt(SPEC, RUNS, Timers::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn timer_numbers_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, Timers::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn timer_numbers_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, Timers::default);
}

#[test]
fn timer_numbers_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, Timers::default);
}
