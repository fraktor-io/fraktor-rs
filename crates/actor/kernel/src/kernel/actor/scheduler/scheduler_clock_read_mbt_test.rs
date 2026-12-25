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

//! #2276: replays `crates/actor/kernel/specs/impl/scheduler_clock_read_impl.qnt` traces
//! on a real [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler),
//! via `quint-connect`.
//!
//! `readClock(t)` starts `next_tick` on a thread of its own and returns once
//! that thread holds the time it read; `lockStep(t)` lets it go on to the
//! wheel lock and waits for it to end. `call(t, delay)` and `fileCall(t)` hold
//! a `schedule_once` in the same way, on the wheel of a system without a
//! thread (`byHand`). After every step the replay compares the number of queued
//! tasks, the tasks that ran with the time they ran at, and how long the step
//! sleeps. Every step is observed when it happens.
//!
//! The controls replay the spec's broken steps. The scheduler leaves a task
//! scheduled after the read in the queue (`queued`), runs a task the wheel
//! passed at the next tick (`fired`), and sleeps at most one tick (`slept`). A
//! call files its own task, and leaves one scheduled after its read (`queued`).

use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use core::result;
use core::time::Duration;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use spin::Mutex;

use super::stale_clock_read_test::{PausedStep, PausingClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, pick_bool, pick_i64, rejected_as_named, run_mbt_with_step, ChannelBoundary,
};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/scheduler_clock_read_impl.qnt";
const SEED: &str = "0x2276";
const SAMPLES: usize = 200;
const STEPS: usize = 20;
const TICK: Duration = Duration::from_millis(10);
/// `WHEEL_SIZE` of the spec.
const WHEEL_SIZE: u32 = 4;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ClockReadState {
  #[serde(deserialize_with = "size_of")]
  queued: usize,
  fired: BTreeSet<(i64, i64)>,
  slept: i64,
}

/// A queued task of the model. The scheduler shows only how many there are.
#[derive(PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Entry {
  id: i64,
}

fn size_of<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<usize, D::Error> {
  BTreeSet::<Entry>::deserialize(deserializer).map(|queued| queued.len())
}

struct World {
  clock: Arc<PausingClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  /// The held steps, and the held calls, which have no outcome.
  paused: BTreeMap<i64, PausedStep<Option<TickOutcome>>>,
  scheduled: i64,
  fired: Arc<Mutex<BTreeSet<(i64, i64)>>>,
  slept: i64,
}

fn in_ticks(duration: Duration) -> i64 {
  (duration.as_nanos() / TICK.as_nanos()) as i64
}

impl World {
  /// The spec starts with a wheel that has caught up with the clock. The wheel
  /// of a system that has not started a thread is moved by hand. A wheel of its
  /// own leaves the queue to its steps, as one with a thread does.
  fn new(by_hand: bool) -> Self {
    let clock = Arc::new(PausingClock::new());
    let installed = Arc::clone(&clock) as Arc<dyn Clock>;
    let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(WHEEL_SIZE);
    let scheduler = Arc::new(if by_hand {
      LightArrayRevolverScheduler::new_with_clock(settings, Arc::new(ChannelBoundary::new()), None, Some(installed))
    } else {
      LightArrayRevolverScheduler::new(settings, installed)
    });
    while scheduler.next_tick() == TickOutcome::Advanced {}
    Self {
      clock,
      scheduler,
      paused: BTreeMap::new(),
      scheduled: 0,
      fired: Arc::new(Mutex::new(BTreeSet::new())),
      slept: 0,
    }
  }

  /// Returns the scheduling call of the next task.
  fn next_call(&mut self, delay: i64) -> Result<impl FnOnce(&LightArrayRevolverScheduler) + Send + 'static> {
    self.scheduled += 1;
    let id = self.scheduled;
    let fired = Arc::clone(&self.fired);
    let clock = Arc::clone(&self.clock);
    let task = FnSchedulerTask::new(move || {
      fired.lock().insert((id, in_ticks(clock.monotonic())));
    });
    let delay = TICK * u32::try_from(delay)?;
    Ok(move |scheduler: &LightArrayRevolverScheduler| {
      scheduler.schedule_once(delay, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
    })
  }

  fn hold(&mut self, t: i64, step: impl FnOnce(&LightArrayRevolverScheduler) -> Option<TickOutcome> + Send + 'static) {
    let held = PausedStep::start(&self.clock, &self.scheduler, 0, step);
    self.paused.insert(t, held);
  }

  /// Lets the step or the call of thread `t` go on to the wheel lock.
  fn release(&mut self, t: i64) -> Result {
    let step = self.paused.remove(&t).ok_or_else(|| io::Error::other(format!("thread {t} has not read the clock")))?;
    self.slept = match step.finish() {
      | Some(TickOutcome::Advanced) | None => 0,
      | Some(TickOutcome::Sleep(duration)) => in_ticks(duration),
      | Some(TickOutcome::Stopped) => return Err(io::Error::other("the scheduler stopped").into()),
    };
    Ok(())
  }
}

#[derive(Default)]
struct ClockReadDriver {
  world: Option<World>,
}

impl ClockReadDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no scheduler before init").into())
  }
}

impl State<ClockReadDriver> for ClockReadState {
  fn from_driver(driver: &ClockReadDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no scheduler before init"))?;
    Ok(Self {
      queued: world.scheduler.inner.queue.with(|queue| queue.len()),
      fired: world.fired.lock().clone(),
      slept: world.slept,
    })
  }
}

impl ReplayDriver for ClockReadDriver {
  type State = ClockReadState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "init" {
      self.world = Some(World::new(pick_bool(step, "hand")?));
      return Ok(());
    }
    let world = self.world()?;
    world.slept = 0;
    match step.action_taken() {
      | "schedule" => {
        world.next_call(pick_i64(step, "delay")?)?(&world.scheduler);
        Ok(())
      },
      | "call" => {
        let call = world.next_call(pick_i64(step, "delay")?)?;
        world.hold(pick_i64(step, "t")?, move |scheduler| {
          call(scheduler);
          None
        });
        Ok(())
      },
      | "elapse" => {
        world.clock.advance(TICK * u32::try_from(pick_i64(step, "ticks")?)?);
        Ok(())
      },
      | "readClock" => {
        world.hold(pick_i64(step, "t")?, |scheduler| Some(scheduler.next_tick()));
        Ok(())
      },
      | "lockStep" | "bugFilesUnseen" | "bugFilesBehind" | "bugSleepsLong" | "fileCall" | "bugCallOnlyQueues"
      | "bugCallFilesUnseen" => world.release(pick_i64(step, "t")?),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ClockReadDriver {
  type State = ClockReadState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_clock_read_matches_quint_spec() {
  run_mbt_with_step("scheduler_clock_read", SPEC, "step", SEED, SAMPLES, STEPS, ClockReadDriver::default());
}

fn rejects(step: &str, at: &str, differs: fn(&ClockReadState, &ClockReadState) -> bool) {
  let config = Config {
    test_name: format!("scheduler_clock_read_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  let driver = ClockReadDriver::default();
  assert_all_rejected([rejected_as_named(step, driver, Some(at), differs, |observed| {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
    } else {
      run_test(observed, config)
    }
  })]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_file_a_task_scheduled_after_the_read() {
  rejects("stepBugFilesUnseen", "bugFilesUnseen", |model, rust| model.queued < rust.queued);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_file_a_task_behind_the_wheel() {
  rejects("stepBugFilesBehind", "bugFilesBehind", |model, rust| model.fired != rust.fired);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_sleep_from_a_stale_time() {
  rejects("stepBugSleepsLong", "bugSleepsLong", |model, rust| model.slept > rust.slept);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_leave_the_task_of_a_call_to_the_next_drive() {
  rejects("stepBugCallOnlyQueues", "bugCallOnlyQueues", |model, rust| model.queued > rust.queued);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_in_which_a_call_files_a_task_scheduled_after_its_read() {
  rejects("stepBugCallFilesUnseen", "bugCallFilesUnseen", |model, rust| model.queued < rust.queued);
}
