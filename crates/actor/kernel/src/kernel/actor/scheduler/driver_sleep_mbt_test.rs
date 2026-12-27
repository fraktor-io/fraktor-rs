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

//! #3245: replays `crates/actor/kernel/specs/impl/scheduler_driver_sleep_impl.qnt`
//! traces on a real [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler)
//! and its own thread, via `quint-connect`.
//!
//! The thread runs the loop of the scheduler and sleeps on a signal that counts how
//! often it is raised (`driver_sleep_test`). `sleepEnds` moves the clock by a tick and
//! ends the sleep without a raise. Each step waits until the thread sleeps again or
//! has ended, and then compares where the thread is, how often its signal was raised,
//! how many sleeps have begun, and how many tasks are queued.
//!
//! The controls replay the spec's broken steps: the former wake of each scheduling
//! call, and a `close` or a drop that leaves the thread asleep.

use alloc::borrow::ToOwned;
use alloc::format;
use alloc::string::String;
use core::result;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::driver_sleep_test::{Sleeping, TICK};
use crate::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, ScheduleError, Scheduler,
};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named_with_start};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/scheduler_driver_sleep_impl.qnt";
const SEED: &str = "0x3245";
const SAMPLES: usize = 100;
const STEPS: usize = 12;
/// The delay of each task, in ticks: more than a walk has.
const LATER: u32 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Thread {
  Asleep,
  Ended,
  /// Not in the model: a step has woken the thread.
  Woken,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SleepState {
  thread: Thread,
  queued: usize,
  raises: usize,
  sleeps: usize,
}

type Scheduled = result::Result<Arc<dyn Cancellable>, ScheduleError>;

fn once(scheduler: &LightArrayRevolverScheduler) -> Scheduled {
  scheduler.schedule_once(TICK * LATER, Arc::new(FnSchedulerTask::new(|| {})), Arc::new(InlineTaskExecutor::new()))
}

fn with_fixed_delay(scheduler: &LightArrayRevolverScheduler) -> Scheduled {
  let task = Arc::new(FnSchedulerTask::new(|| {}));
  scheduler.schedule_with_fixed_delay(TICK * LATER, TICK, task, Arc::new(InlineTaskExecutor::new()))
}

fn at_fixed_rate(scheduler: &LightArrayRevolverScheduler) -> Scheduled {
  let task = Arc::new(FnSchedulerTask::new(|| {}));
  scheduler.schedule_at_fixed_rate(TICK * LATER, TICK, task, Arc::new(InlineTaskExecutor::new()))
}

#[derive(Default)]
struct SleepDriver {
  world: Option<Sleeping>,
}

fn accepted(scheduled: Scheduled) -> Result {
  scheduled.map(drop).map_err(|error| io::Error::other(format!("an open scheduler refused a task: {error:?}")).into())
}

impl State<SleepDriver> for SleepState {
  fn from_driver(driver: &SleepDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no scheduler before init"))?;
    let thread = if world.has_ended() {
      Thread::Ended
    } else if world.is_asleep() {
      Thread::Asleep
    } else {
      Thread::Woken
    };
    Ok(Self { thread, queued: world.queued(), raises: world.raises(), sleeps: world.sleeps() })
  }
}

impl ReplayDriver for SleepDriver {
  type State = SleepState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if starts_a_trace(step) {
      self.world = Some(Sleeping::start());
      return Ok(());
    }
    let world = self.world.as_mut().ok_or_else(|| io::Error::other("no scheduler before init"))?;
    match step.action_taken() {
      | "scheduleOnce" | "bugScheduleWakes" => accepted(once(world.scheduler())),
      | "scheduleWithFixedDelay" => accepted(with_fixed_delay(world.scheduler())),
      | "scheduleAtFixedRate" => accepted(at_fixed_rate(world.scheduler())),
      | "refuse" => match once(world.scheduler()) {
        | Err(ScheduleError::SchedulerShutDown(_)) => Ok(()),
        | Err(error) => Err(io::Error::other(format!("refused for another reason: {error:?}")).into()),
        | Ok(_) => Err(io::Error::other("a closed scheduler took a task").into()),
      },
      | "sleepEnds" => {
        world.sleep_ends_after(TICK);
        Ok(())
      },
      | "close" | "bugCloseIsSilent" => {
        world.close();
        Ok(())
      },
      | "dropScheduler" | "bugDropIsSilent" => {
        world.drop_scheduler();
        Ok(())
      },
      | "rest" => Ok(()),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SleepDriver {
  type State = SleepState;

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
    test_name: format!("scheduler_driver_sleep_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some("scheduler_driver_sleep_impl".to_owned()),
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
fn scheduler_driver_sleep_matches_quint_spec() {
  replay("step", SleepDriver::default()).unwrap_or_else(|error| panic!("{error:#}"));
}

fn rejects(step: &str, at: &str, differs: fn(&SleepState, &SleepState) -> bool) {
  assert_all_rejected([rejected_as_named_with_start(
    step,
    SleepDriver::default(),
    Some(at),
    differs,
    starts_a_trace,
    None,
    |observed| replay(step, observed),
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_a_scheduling_call_wakes_the_thread() {
  rejects("mutantStepScheduleWakes", "bugScheduleWakes", |model, rust| {
    rust.thread == Thread::Asleep
      && rust.raises == 0
      && model.raises == 1
      && model.sleeps == rust.sleeps + 1
      && model.queued < rust.queued
  });
}

fn leaves_the_thread_asleep(model: &SleepState, rust: &SleepState) -> bool {
  (model.thread, model.raises) == (Thread::Asleep, 0) && (rust.thread, rust.raises) == (Thread::Ended, 1)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_close_leaves_the_thread_asleep() {
  rejects("mutantStepCloseIsSilent", "bugCloseIsSilent", leaves_the_thread_asleep);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_a_drop_leaves_the_thread_asleep() {
  rejects("mutantStepDropIsSilent", "bugDropIsSilent", leaves_the_thread_asleep);
}
