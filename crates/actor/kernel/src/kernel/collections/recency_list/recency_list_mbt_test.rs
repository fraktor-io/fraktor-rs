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

//! Replays the runs of `specs/boundary/recency_list_boundary.qnt` on a real
//! [`RecencyList`] and compares every observable after each step. The run
//! `trackRecencyTest` follows Pekko v2.0.0's `RecencyListSpec.scala:34-119`.

use alloc::{format, sync::Arc, vec::Vec};
use core::{
  cmp,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::RecencyList;
use crate::kernel::tests::{assert_rejects_broken_runs, named_mbt_config, pick_value, BrokenRun};
use crate::kernel::timing::clock::Clock;

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/recency_list_boundary.qnt";
const SEED: &str = "0x1203";
/// The keys that the runs of the spec use.
const KEY_COUNT: u8 = 26;

/// The clock of the spec, which counts seconds.
#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn current_time(&self) -> i64 {
    self.0.load(Ordering::Relaxed) as i64
  }

  fn earlier_time(&self, duration: Duration) -> i64 {
    self.current_time() - duration.as_secs() as i64
  }
}

/// Equality and order look only at the key, so the tag shows which of two
/// equal values the list holds and returns.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Item {
  key: u8,
  tag: u8,
}

impl Item {
  const fn held(self) -> (u8, u8) {
    (self.key, self.tag)
  }
}

impl PartialEq for Item {
  fn eq(&self, other: &Self) -> bool {
    self.key == other.key
  }
}

impl Eq for Item {}

impl PartialOrd for Item {
  fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Item {
  fn cmp(&self, other: &Self) -> cmp::Ordering {
    self.key.cmp(&other.key)
  }
}

/// The part of the state of the spec that a caller of the list can see.
#[derive(Deserialize)]
struct Modelled {
  order: Vec<Item>,
  removed: Vec<Item>,
}

/// What every query of the list answers, and what the last call returned.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(from = "Modelled")]
struct Observation {
  least_to_most: Vec<(u8, u8)>,
  most_to_least: Vec<(u8, u8)>,
  len: usize,
  is_empty: bool,
  contains: Vec<u8>,
  removed: Vec<(u8, u8)>,
}

impl From<Modelled> for Observation {
  fn from(Modelled { order, removed }: Modelled) -> Self {
    let least_to_most: Vec<_> = order.iter().map(|item| item.held()).collect();
    let mut contains: Vec<_> = order.iter().map(|item| item.key).collect();
    contains.sort_unstable();
    Self {
      most_to_least: least_to_most.iter().rev().copied().collect(),
      len: least_to_most.len(),
      is_empty: least_to_most.is_empty(),
      least_to_most,
      contains,
      removed: removed.into_iter().map(Item::held).collect(),
    }
  }
}

impl Observation {
  /// Returns the name of the first field that differs from `other`.
  fn first_difference(&self, other: &Self) -> Option<&'static str> {
    [
      ("least_to_most", self.least_to_most != other.least_to_most),
      ("most_to_least", self.most_to_least != other.most_to_least),
      ("len", self.len != other.len),
      ("is_empty", self.is_empty != other.is_empty),
      ("contains", self.contains != other.contains),
      ("removed", self.removed != other.removed),
    ]
    .into_iter()
    .find_map(|(field, differs)| differs.then_some(field))
  }
}

struct RecencyListDriver {
  list: RecencyList<Item>,
  clock: Arc<ManualClock>,
  removed: Vec<Item>,
}

impl Default for RecencyListDriver {
  fn default() -> Self {
    let clock = Arc::<ManualClock>::default();
    Self { list: RecencyList::new(clock.clone()), clock, removed: Vec::new() }
  }
}

impl ReplayDriver for RecencyListDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let count = || pick_value::<usize>(step, "count");
    let skip = || pick_value::<usize>(step, "skip");
    let window = || pick_value::<u64>(step, "window").map(Duration::from_secs);
    let item = |tag| Result::Ok(Item { key: pick_value(step, "key")?, tag });
    self.removed = match step.action_taken() {
      | "Init" => {
        *self = Self::default();
        Vec::new()
      },
      | "Tick" => {
        self.clock.0.fetch_add(1, Ordering::Relaxed);
        Vec::new()
      },
      | "Update" => {
        self.list.update(item(pick_value(step, "tag")?)?);
        Vec::new()
      },
      | "Remove" => {
        self.list.remove(&item(0)?);
        Vec::new()
      },
      | "RemoveLeastRecent" => self.list.remove_least_recent(count()?),
      | "RemoveLeastRecentSkipping" => self.list.remove_least_recent_skipping(count()?, skip()?),
      | "RemoveMostRecent" => self.list.remove_most_recent(count()?),
      | "RemoveMostRecentSkipping" => self.list.remove_most_recent_skipping(count()?, skip()?),
      | "RemoveLeastRecentOutside" => self.list.remove_least_recent_outside(window()?),
      | "RemoveMostRecentWithin" => self.list.remove_most_recent_within(window()?),
      | other => return Err(io::Error::other(format!("unknown action `{other}`")).into()),
    };
    Ok(())
  }

  fn observe_state(&self) -> Result<Observation> {
    Ok(Observation {
      least_to_most: self.list.least_to_most_recent().map(|item| item.held()).collect(),
      most_to_least: self.list.most_to_least_recent().map(|item| item.held()).collect(),
      len: self.list.len(),
      is_empty: self.list.is_empty(),
      contains: (0..KEY_COUNT).filter(|key| self.list.contains(&Item { key: *key, tag: 0 })).collect(),
      removed: self.removed.iter().map(|item| item.held()).collect(),
    })
  }
}

impl Driver for RecencyListDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<RecencyListDriver> for Observation {
  fn from_driver(driver: &RecencyListDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Replays the run `run` of the spec in `mode`.
fn replay_run<D>(mode: ReplayMode, run: &str, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = named_mbt_config(SPEC, run, SEED);
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn replays_each_run(mode: ReplayMode) {
  for run in ["trackRecencyTest", "updateKeepsHeldValueTest", "windowBoundaryTest", "countClippingTest"] {
    if let Err(error) = replay_run(mode, run, RecencyListDriver::default()) {
      panic!("{run}: {error:#}");
    }
  }
}

/// Each run breaks one rule of the spec, and the order of the list is the first
/// observable that tells the broken rule from the real one.
fn rejects_each_broken_run(mode: ReplayMode) {
  let controls = [
    // An update puts the given value in the place of the equal one that is held.
    ("mutantUpdateReplacesTheHeldValueTest", 5, "Update"),
    // An update moves the value and keeps its old time.
    ("mutantUpdateKeepsTheOldStampTest", 6, "RemoveLeastRecentOutside"),
    // A value on the boundary of the window counts as outside it.
    ("mutantOutsideTakesTheBoundaryTest", 7, "RemoveLeastRecentOutside"),
    // A value on the boundary of the window counts as within it.
    ("mutantWithinTakesTheBoundaryTest", 8, "RemoveMostRecentWithin"),
    // The most recent values are taken from the least recent end.
    ("mutantMostRecentCountsFromTheLeastTest", 35, "RemoveMostRecent"),
  ]
  .map(|(run, step, at)| BrokenRun::<Observation> {
    run,
    step,
    at,
    differs: |model, rust| model.first_difference(rust) == Some("least_to_most"),
  });
  assert_rejects_broken_runs(&controls, RecencyListDriver::default, |run, observed| replay_run(mode, run, observed));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recency_list_mbt() {
  replays_each_run(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn recency_list_mbt_rejects_each_broken_run() {
  rejects_each_broken_run(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn recency_list_replays_each_cached_run() {
  replays_each_run(ReplayMode::Cache);
}

#[test]
fn recency_list_rejects_each_cached_broken_run() {
  rejects_each_broken_run(ReplayMode::Cache);
}
