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

//! Replays the runs of `specs/boundary/segmented_recency_list_boundary.qnt`
//! on a real [`SegmentedRecencyList`] and compares every observable after
//! each step.

use alloc::{format, sync::Arc, vec::Vec};
use core::{
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};
use std::io;

use fraktor_actor_port::Clock;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::SegmentedRecencyList;
use crate::kernel::tests::{assert_rejects_broken_runs, named_mbt_config, pick_value, BrokenRun};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/segmented_recency_list_boundary.qnt";
const SEED: &str = "0x1203";
/// The keys that the runs of the spec use.
pub(super) const KEY_COUNT: u8 = 16;

/// The clock of the spec, which counts seconds.
#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Operation {
  Update(u8),
  UpdateLimits(Vec<usize>),
  EvictOverLimit,
  AdvanceTime(u64),
  Expire(u64),
}

impl Operation {
  fn of(step: &dyn StepView) -> Result<Self> {
    Ok(match step.action_taken() {
      | "Update" => Self::Update(pick_value(step, "key")?),
      | "UpdateLimits" => Self::UpdateLimits(pick_value(step, "limits")?),
      | "EvictOverLimit" => Self::EvictOverLimit,
      | "AdvanceTime" => Self::AdvanceTime(pick_value(step, "seconds")?),
      | "Expire" => Self::Expire(pick_value(step, "window")?),
      | other => return Err(io::Error::other(format!("unknown action `{other}`")).into()),
    })
  }
}

pub(super) struct Runtime {
  list: SegmentedRecencyList<u8>,
  clock: Arc<ManualClock>,
  levels: usize,
}

impl Runtime {
  pub(super) fn new(limits: &[usize], clock_enabled: bool) -> Self {
    let clock = Arc::<ManualClock>::default();
    let list = if clock_enabled {
      SegmentedRecencyList::new(limits, Some(clock.clone()))
    } else {
      SegmentedRecencyList::empty(limits)
    }
    .expect("the model has a segment");
    Self { list, clock, levels: limits.len() }
  }

  pub(super) fn apply(&mut self, operation: &Operation) -> Vec<u8> {
    match operation {
      | Operation::Update(key) => {
        self.list.update(*key);
      },
      | Operation::UpdateLimits(limits) => {
        self.list.update_limits(limits).expect("the model keeps the number of segments");
      },
      | Operation::EvictOverLimit => return self.list.remove_least_recent_over_limit(),
      | Operation::AdvanceTime(seconds) => {
        self.clock.0.fetch_add(*seconds, Ordering::Relaxed);
      },
      | Operation::Expire(seconds) => {
        return self
          .list
          .remove_overall_least_recent_outside(Duration::from_secs(*seconds))
          .expect("the model expires values only with a clock")
      },
    }
    Vec::new()
  }

  pub(super) fn observe(&self, removed: Vec<u8>) -> Observation {
    Observation {
      removed,
      segments: (0..self.levels).map(|level| self.list.least_to_most_recent_of(level).copied().collect()).collect(),
      sizes: (0..self.levels).map(|level| self.list.len_of(level)).collect(),
      len: self.list.len(),
      is_empty: self.list.is_empty(),
      contains: (0..KEY_COUNT).filter(|key| self.list.contains(key)).collect(),
    }
  }
}

/// The part of the state of the spec that a caller of the list can see.
#[derive(Deserialize)]
pub(super) struct Modelled {
  pub(super) segments: Vec<Vec<u8>>,
  pub(super) removed: Vec<u8>,
}

/// What every query of the list answers, and what the last call returned.
#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(from = "Modelled")]
pub(super) struct Observation {
  pub(super) removed: Vec<u8>,
  pub(super) segments: Vec<Vec<u8>>,
  pub(super) sizes: Vec<usize>,
  pub(super) len: usize,
  is_empty: bool,
  contains: Vec<u8>,
}

impl From<Modelled> for Observation {
  fn from(Modelled { segments, removed }: Modelled) -> Self {
    let sizes = segments.iter().map(Vec::len).collect();
    let mut contains: Vec<_> = segments.iter().flatten().copied().collect();
    contains.sort_unstable();
    let len = contains.len();
    Self { removed, segments, sizes, len, is_empty: len == 0, contains }
  }
}

#[derive(Default)]
struct SegmentedRecencyListDriver {
  runtime: Option<Runtime>,
  removed: Vec<u8>,
}

fn not_begun() -> io::Error {
  io::Error::other("the trace has not begun")
}

impl ReplayDriver for SegmentedRecencyListDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      let limits: Vec<usize> = pick_value(step, "limits")?;
      *self = Self { runtime: Some(Runtime::new(&limits, pick_value(step, "clockEnabled")?)), removed: Vec::new() };
      return Ok(());
    }
    self.removed = self.runtime.as_mut().ok_or_else(not_begun)?.apply(&Operation::of(step)?);
    Ok(())
  }

  fn observe_state(&self) -> Result<Observation> {
    Ok(self.runtime.as_ref().ok_or_else(not_begun)?.observe(self.removed.clone()))
  }
}

impl Driver for SegmentedRecencyListDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SegmentedRecencyListDriver> for Observation {
  fn from_driver(driver: &SegmentedRecencyListDriver) -> Result<Self> {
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
  for run in ["twoSegmentsTest", "fourSegmentsTest", "updatedLimitsTest", "overallRecencyTest", "deferredLimitsTest"] {
    if let Err(error) = replay_run(mode, run, SegmentedRecencyListDriver::default()) {
      panic!("{run}: {error:#}");
    }
  }
}

/// Each run breaks one rule of the spec in its last step.
fn rejects_each_broken_run(mode: ReplayMode) {
  let controls: [BrokenRun<Observation>; 3] = [
    // A segment over its limit sends its most recent value down.
    BrokenRun {
      run: "mutantUpdateDemotesTheNewestTest",
      step: 13,
      at: "Update",
      differs: |model, rust| model.segments != rust.segments && model.removed == rust.removed,
    },
    // An eviction leaves the protected segments over their limits.
    BrokenRun {
      run: "mutantEvictSkipsTheRebalanceTest",
      step: 16,
      at: "EvictOverLimit",
      differs: |model, rust| model.segments != rust.segments && model.removed == rust.removed,
    },
    // An expiry returns the most recent of the expired values first.
    BrokenRun {
      run: "mutantExpireReversesTheOrderTest",
      step: 31,
      at: "Expire",
      differs: |model, rust| model.removed != rust.removed && model.segments == rust.segments,
    },
  ];
  assert_rejects_broken_runs(&controls, SegmentedRecencyListDriver::default, |run, observed| {
    replay_run(mode, run, observed)
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn segmented_recency_list_mbt() {
  replays_each_run(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn segmented_recency_list_mbt_rejects_each_broken_run() {
  rejects_each_broken_run(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn segmented_recency_list_replays_each_cached_run() {
  replays_each_run(ReplayMode::Cache);
}

#[test]
fn segmented_recency_list_rejects_each_cached_broken_run() {
  rejects_each_broken_run(ReplayMode::Cache);
}
