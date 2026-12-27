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

//! #2829: replays `crates/actor/kernel/specs/impl/scheduler_driver_log_impl.qnt`
//! traces on a real [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler)
//! and its own thread, via `quint-connect`.
//!
//! A task holds the thread in a tick, and `close` runs on another thread. `close` waits
//! on a signal whose time is over when the replay says so (`driver_log_release_test`).
//! Each step waits for what follows from it. Then the replay compares where the thread
//! and `close` are, whether the scheduler refuses tasks, whether it or its thread still
//! holds the event stream, the level and the filter of the system, and how many uncaught
//! failures were logged.
//!
//! The controls replay the spec's broken steps: a `close` that keeps the handle when its
//! wait runs out or when the scheduler stopped itself, a second `close` that takes
//! the handle too early, and a late failure that is not logged though the system exists.

use alloc::borrow::ToOwned;
use alloc::format;
use alloc::string::String;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::driver_log_release_test::{Rig, TickEnd};
use crate::kernel::tests::{assert_all_rejected, rejected_as_named_with_start};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/scheduler_driver_log_impl.qnt";
const SEED: &str = "0x2829";
const SAMPLES: usize = 100;
const STEPS: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Thread {
  Idle,
  InTick,
  Gone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Closer {
  NotCalled,
  Waiting,
  Returned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Log {
  Held,
  Released,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct LogState {
  thread: Thread,
  closer: Closer,
  log: Log,
  stopped: bool,
  dropped: bool,
  system: bool,
  lines: usize,
}

#[derive(Default)]
struct LogDriver {
  rig: Option<Rig>,
  /// The last answer of the scheduler, for the time after its drop.
  stopped: bool,
}

impl State<LogDriver> for LogState {
  fn from_driver(driver: &LogDriver) -> Result<Self> {
    let rig = driver.rig.as_ref().ok_or_else(|| io::Error::other("no scheduler before init"))?;
    let thread = match (rig.threads(), rig.is_in_tick()) {
      | (0, _) => Thread::Gone,
      | (_, true) => Thread::InTick,
      | (_, false) => Thread::Idle,
    };
    let closer = match (rig.close_was_called(), rig.close_has_returned()) {
      | (false, _) => Closer::NotCalled,
      | (true, false) => Closer::Waiting,
      | (true, true) => Closer::Returned,
    };
    let log = match (rig.holds_log(), rig.releases()) {
      | (true, 0) => Log::Held,
      | (false, 1) => Log::Released,
      | (held, releases) => {
        return Err(io::Error::other(format!("released {releases} times, still held: {held}")).into());
      },
    };
    Ok(Self {
      thread,
      closer,
      log,
      stopped: driver.stopped,
      dropped: rig.is_stopped().is_none(),
      system: rig.has_system(),
      lines: rig.uncaught().len(),
    })
  }
}

impl ReplayDriver for LogDriver {
  type State = LogState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if starts_a_trace(step) {
      *self = Self { rig: Some(Rig::start()), stopped: false };
      return Ok(());
    }
    let rig = self.rig.as_mut().ok_or_else(|| io::Error::other("no scheduler before init"))?;
    match step.action_taken() {
      | "beginTick" => rig.begin_tick(),
      | "endTick" => rig.end_tick(TickEnd::Cleanly),
      | "failTick" | "bugLateFailureIsSilent" => rig.end_tick(TickEnd::WithDriverFailure),
      | "failTickForGood" => rig.end_tick(TickEnd::WithDriverFailureForGood),
      | "close" | "bugStoppedKeepsLog" => rig.close(),
      | "closeAgain" | "bugSecondCloseTakesLog" => rig.close_again(),
      | "waitRunsOut" | "bugTimeoutKeepsLog" => rig.wait_runs_out(),
      | "dropScheduler" => rig.drop_scheduler(),
      | "dropSystem" => rig.drop_system(),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    self.stopped = rig.is_stopped().unwrap_or(self.stopped);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LogDriver {
  type State = LogState;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn starts_a_trace(step: &dyn StepView) -> bool {
  step.action_taken() == "init"
}

/// Replays the walks of `step`.
fn replay<D>(step: &str, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("scheduler_driver_log_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("scheduler_driver_log_impl".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_driver_log_matches_quint_spec() {
  replay("step", LogDriver::default()).unwrap_or_else(|error| panic!("{error:#}"));
}

fn rejects(step: &str, at: &str, differs: fn(&LogState, &LogState) -> bool) {
  assert_all_rejected([rejected_as_named_with_start(
    step,
    LogDriver::default(),
    Some(at),
    differs,
    starts_a_trace,
    None,
    |observed| replay(step, observed),
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_a_close_that_times_out_keeps_the_log() {
  rejects("mutantStepTimeoutKeepsLog", "bugTimeoutKeepsLog", |model, rust| {
    (model.closer, model.log, rust.closer, rust.log) == (Closer::Returned, Log::Held, Closer::Returned, Log::Released)
      && rust.thread == Thread::InTick
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_the_close_of_a_stopped_scheduler_keeps_the_log() {
  rejects("mutantStepStoppedKeepsLog", "bugStoppedKeepsLog", |model, rust| {
    (model.closer, model.log, rust.closer, rust.log) == (Closer::Returned, Log::Held, Closer::Returned, Log::Released)
      && rust.thread == Thread::Gone
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_a_second_close_takes_the_log() {
  rejects("mutantStepSecondCloseTakesLog", "bugSecondCloseTakesLog", |model, rust| {
    (model.closer, model.log, rust.closer, rust.log) == (Closer::Waiting, Log::Released, Closer::Waiting, Log::Held)
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_a_late_failure_is_not_logged() {
  rejects("mutantStepLateFailureIsSilent", "bugLateFailureIsSilent", |model, rust| {
    rust.lines == model.lines + 1 && rust.system && (model.log, rust.log) == (Log::Released, Log::Released)
  });
}
