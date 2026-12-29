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

//! Replays the runs of `specs/boundary/frequency_list_boundary.qnt` on a real
//! [`FrequencyList`] and compares every observable after each step.

use alloc::{collections::BTreeMap, format, sync::Arc, vec::Vec};
use core::{
  result,
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::io;

use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::{FrequencyList, FrequencyListError};
use crate::kernel::tests::{assert_rejects_broken_runs, named_mbt_config, pick_value, BrokenRun};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/frequency_list_boundary.qnt";
const SEED: &str = "0x1203";

pub(super) type Key = u64;
pub(super) const KEYS: [Key; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Operation {
  Tick(u64),
  Update(Key),
  Remove(Key),
  Least(usize, Option<Key>),
  Most(usize, Option<Key>),
  Oldest(usize),
  Newest(usize),
  Outside(u64),
  Within(u64),
}

impl Operation {
  fn of(step: &dyn StepView) -> Result<Self> {
    let key = || pick_value::<Key>(step, "key");
    let count = || pick_value::<usize>(step, "count");
    let window = || pick_value::<u64>(step, "window");
    // The spec writes 0 for a removal that skips nothing.
    let skip = || pick_value::<Key>(step, "skip").map(|key| (key != 0).then_some(key));
    Ok(match step.action_taken() {
      | "Tick" => Self::Tick(1),
      | "Update" => Self::Update(key()?),
      | "Remove" => Self::Remove(key()?),
      | "Least" => Self::Least(count()?, skip()?),
      | "Most" => Self::Most(count()?, skip()?),
      | "Oldest" => Self::Oldest(count()?),
      | "Newest" => Self::Newest(count()?),
      | "Outside" => Self::Outside(window()?),
      | "Within" => Self::Within(window()?),
      | other => return Err(io::Error::other(format!("unknown action `{other}`")).into()),
    })
  }

  pub(super) fn requires_clock(self) -> bool {
    matches!(self, Self::Oldest(_) | Self::Newest(_) | Self::Outside(_) | Self::Within(_))
  }
}

#[derive(Deserialize)]
struct ModelledBucket {
  keys: Vec<Key>,
}

#[derive(Deserialize)]
struct ModelledEntry {
  accesses: u64,
}

/// The part of the state of the spec that a caller of the list can see.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Modelled {
  buckets: Vec<ModelledBucket>,
  entries: BTreeMap<Key, ModelledEntry>,
  oldest_first: Vec<Key>,
  newest_first: Vec<Key>,
  removed: Vec<Key>,
  unsupported: bool,
}

/// What every query of the list answers, and what the last call returned.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(from = "Modelled")]
pub(super) struct Observation {
  pub(super) frequency: Vec<Key>,
  pub(super) reverse_frequency: Vec<Key>,
  pub(super) oldest_first: Vec<Key>,
  pub(super) newest_first: Vec<Key>,
  pub(super) members: Vec<Key>,
  pub(super) len: usize,
  pub(super) empty: bool,
  pub(super) removed: Vec<Key>,
  pub(super) unsupported: bool,
}

impl From<Modelled> for Observation {
  fn from(modelled: Modelled) -> Self {
    let frequency: Vec<_> = modelled.buckets.into_iter().flat_map(|bucket| bucket.keys).collect();
    let members: Vec<_> =
      modelled.entries.into_iter().filter(|(_, entry)| entry.accesses > 0).map(|(key, _)| key).collect();
    Self {
      reverse_frequency: frequency.iter().rev().copied().collect(),
      frequency,
      oldest_first: modelled.oldest_first,
      newest_first: modelled.newest_first,
      len: members.len(),
      empty: members.is_empty(),
      members,
      removed: modelled.removed,
      unsupported: modelled.unsupported,
    }
  }
}

#[derive(Default)]
struct TestClock(AtomicU64);

impl Clock for TestClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

pub(super) struct Runtime {
  pub(super) list: FrequencyList<Key>,
  clock: Arc<TestClock>,
}

impl Runtime {
  pub(super) fn new(aging: bool, track_recency: bool) -> Self {
    let clock = Arc::new(TestClock::default());
    let list = if track_recency { FrequencyList::new(aging, Some(clock.clone())) } else { FrequencyList::empty(aging) };
    Self { list, clock }
  }

  pub(super) fn contains(&self, key: Key) -> bool {
    self.list.contains(&key)
  }

  pub(super) fn apply(&mut self, operation: Operation) -> Observation {
    match self.execute(operation) {
      | Ok(removed) => self.observe(removed, false),
      | Err(FrequencyListError::OverallRecencyNotEnabled) => self.observe(Vec::new(), true),
    }
  }

  fn execute(&mut self, operation: Operation) -> result::Result<Vec<Key>, FrequencyListError> {
    match operation {
      | Operation::Tick(amount) => {
        self.clock.0.fetch_add(amount, Ordering::Relaxed);
      },
      | Operation::Update(key) => {
        self.list.update(key);
      },
      | Operation::Remove(key) => {
        self.list.remove(key);
      },
      | Operation::Least(n, None) => return Ok(self.list.remove_least_frequent(n)),
      | Operation::Least(n, Some(skip)) => return Ok(self.list.remove_least_frequent_skipping(n, &skip)),
      | Operation::Most(n, None) => return Ok(self.list.remove_most_frequent(n)),
      | Operation::Most(n, Some(skip)) => return Ok(self.list.remove_most_frequent_skipping(n, &skip)),
      | Operation::Oldest(n) => return self.list.remove_overall_least_recent(n),
      | Operation::Newest(n) => return self.list.remove_overall_most_recent(n),
      | Operation::Outside(window) => {
        return self.list.remove_overall_least_recent_outside(Duration::from_secs(window))
      },
      | Operation::Within(window) => return self.list.remove_overall_most_recent_within(Duration::from_secs(window)),
    }
    Ok(Vec::new())
  }

  pub(super) fn observe(&self, removed: Vec<Key>, unsupported: bool) -> Observation {
    // One extra value makes an overlong traversal differ even if its prefix is correct.
    let limit = KEYS.len() + 1;
    Observation {
      frequency: self.list.least_to_most_frequent().take(limit).copied().collect(),
      reverse_frequency: self.list.most_to_least_frequent().take(limit).copied().collect(),
      oldest_first: self.list.overall_least_to_most_recent().take(limit).copied().collect(),
      newest_first: self.list.overall_most_to_least_recent().take(limit).copied().collect(),
      members: KEYS.into_iter().filter(|&key| self.contains(key)).collect(),
      len: self.list.len(),
      empty: self.list.is_empty(),
      removed,
      unsupported,
    }
  }
}

#[derive(Default)]
struct FrequencyListDriver {
  runtime: Option<Runtime>,
  observed: Option<Observation>,
}

fn not_begun() -> io::Error {
  io::Error::other("the trace has not begun")
}

impl ReplayDriver for FrequencyListDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.observed = Some(if step.action_taken() == "Init" {
      let runtime = self.runtime.insert(Runtime::new(pick_value(step, "aging")?, pick_value(step, "trackRecency")?));
      runtime.observe(Vec::new(), false)
    } else {
      self.runtime.as_mut().ok_or_else(not_begun)?.apply(Operation::of(step)?)
    });
    Ok(())
  }

  fn observe_state(&self) -> Result<Observation> {
    Ok(self.observed.clone().ok_or_else(not_begun)?)
  }
}

impl Driver for FrequencyListDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<FrequencyListDriver> for Observation {
  fn from_driver(driver: &FrequencyListDriver) -> Result<Self> {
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
  for run in [
    "movesBetweenBucketsTest",
    "updatesBothRecencyDirectionsTest",
    "recencyWindowsExcludeTheCutoffTest",
    "agingPromotesNewKeysPastOlderEntriesTest",
    "agingCanFallAfterSkippingTest",
    "disabledRecencyRejectsRemovalTest",
  ] {
    if let Err(error) = replay_run(mode, run, FrequencyListDriver::default()) {
      panic!("{run}: {error:#}");
    }
  }
}

/// Each run breaks one rule of the spec, and the last step shows it.
fn rejects_each_broken_run(mode: ReplayMode) {
  let controls: [BrokenRun<Observation>; 3] = [
    // An update leaves a held value in its bucket.
    BrokenRun {
      run: "mutantUpdateKeepsTheFrequencyTest",
      step: 7,
      at: "Update",
      differs: |model, rust| model.frequency != rust.frequency,
    },
    // An update moves a held value in one direction of the overall order only.
    BrokenRun {
      run: "mutantUpdateLeavesTheReverseRecencyTest",
      step: 5,
      at: "Update",
      differs: |model, rust| model.newest_first != rust.newest_first && model.oldest_first == rust.oldest_first,
    },
    // A removal does not age the list, so the next new value enters too low.
    BrokenRun {
      run: "mutantLeastKeepsTheAgeTest",
      step: 8,
      at: "Update",
      differs: |model, rust| model.frequency != rust.frequency,
    },
  ];
  assert_rejects_broken_runs(&controls, FrequencyListDriver::default, |run, observed| replay_run(mode, run, observed));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn frequency_list_mbt() {
  replays_each_run(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn frequency_list_mbt_rejects_each_broken_run() {
  rejects_each_broken_run(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn frequency_list_replays_each_cached_run() {
  replays_each_run(ReplayMode::Cache);
}

#[test]
fn frequency_list_rejects_each_cached_broken_run() {
  rejects_each_broken_run(ReplayMode::Cache);
}
