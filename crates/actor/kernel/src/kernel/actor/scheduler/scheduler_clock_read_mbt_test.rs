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

//! #2276, #3020, #3044, #3067: replays `crates/actor/kernel/specs/impl/scheduler_clock_read_impl.qnt` traces
//! on a real [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler),
//! via `quint-connect`.
//!
//! `readClock(t)` starts a step on a thread of its own and returns once
//! that thread holds the time it read; `lockStep(t)` lets it go on to the
//! wheel lock and waits for it to end. `call(t, delay)` and `fileCall(t)` hold
//! a `schedule_once` in the same way, on the wheel of a system without a
//! thread (`byHand`). Otherwise the wheel has a thread, whose ticks the replay
//! makes, and `driveBeside` drives the wheel by hand as well. After every step the replay compares the number of queued
//! tasks, the tasks that ran with the time they ran at, and how long the step
//! sleeps. Every step is observed when it happens.
//!
//! The controls replay the spec's broken steps. A drive does not touch a wheel
//! that has a thread (`queued`, `fired`). A step files a task scheduled after its
//! read too (`queued`), and does not sleep from a time read before the wheel moved
//! (`slept`). A call files its own task, so that the next step runs it when the
//! wheel has passed its tick (`fired`), and leaves one scheduled after its read
//! (`queued`).

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use core::result;
use core::time::Duration;
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestConfig, RunConfig},
  Config, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};
use spin::Mutex;

use super::stale_clock_read_test::{PausedStep, PausingClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::wheel::TickDriver;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, pick_bool, pick_i64, rejected_as_named_with_start, ChannelBoundary, CondvarSignal,
};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{Clock, WakeSignal, WakeSignalFactory};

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

/// The platform of the scheduler's thread. The thread does nothing of its own:
/// the replay makes its ticks.
struct ReplayedThread;

impl ThreadSpawner for ReplayedThread {
  fn spawn(&self, _name: &str, _body: Box<dyn FnOnce() + Send>) -> result::Result<(), NoThread> {
    Ok(())
  }
}

impl WakeSignalFactory for ReplayedThread {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

struct World {
  by_hand: bool,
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
  /// of a system that has not started a thread is moved by hand.
  fn new(by_hand: bool) -> Self {
    let clock = Arc::new(PausingClock::new());
    let installed = Arc::clone(&clock) as Arc<dyn Clock>;
    let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(WHEEL_SIZE);
    let boundary = Arc::new(ChannelBoundary::new());
    let scheduler = Arc::new(LightArrayRevolverScheduler::new_with_clock(settings, boundary, None, Some(installed)));
    while scheduler.next_tick() == TickOutcome::Advanced {}
    if !by_hand {
      let threads = MonitorableThreadFactory::new("wheel", Some(Arc::new(ReplayedThread)));
      LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(threads), Some(&ReplayedThread))
        .expect("the thread starts");
    }
    Self {
      by_hand,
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

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["state"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if starts_a_trace(step) {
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
        let by_hand = world.by_hand;
        world.hold(pick_i64(step, "t")?, move |scheduler| {
          Some(if by_hand { scheduler.next_tick() } else { scheduler.inner.driver_tick(TickDriver::Background) })
        });
        Ok(())
      },
      | "driveBeside" | "bugStepsBeside" => {
        world.scheduler.fire_due_tasks(&|| {});
        world.scheduler.fire_due_tasks_in_turn(&|| {});
        world.scheduler.next_tick();
        Ok(())
      },
      | "lockStep" | "bugLeavesUnseen" | "bugSleepsLong" | "fileCall" | "bugCallOnlyQueues" | "bugCallFilesUnseen"
      | "bugFilesBehind" | "bugFilesNextTick" => world.release(pick_i64(step, "t")?),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ClockReadDriver {
  type State = ClockReadState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn starts_a_trace(step: &dyn StepView) -> bool {
  step.action_taken() == "start"
}

/// The walks of `step` from the first state of a replay.
fn walks(step: &str) -> TestConfig<RunConfig> {
  TestConfig {
    test_name: format!("scheduler_clock_read_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("scheduler_clock_read_impl")),
      init: Some(String::from("start")),
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  }
}

fn replay<D>(config: TestConfig<RunConfig>, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_clock_read_matches_quint_spec() {
  replay(walks("step"), ClockReadDriver::default()).unwrap_or_else(|error| panic!("{error:#}"));
}

fn rejects(step: &str, at: &str, differs: fn(&ClockReadState, &ClockReadState) -> bool) {
  let driver = ClockReadDriver::default();
  assert_all_rejected([rejected_as_named_with_start(
    step,
    driver,
    Some(at),
    differs,
    starts_a_trace,
    None,
    |observed| replay(walks(step), observed),
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_step_a_wheel_beside_its_thread() {
  rejects("stepBugStepsBeside", "bugStepsBeside", |model, rust| {
    model.queued < rust.queued || model.fired.len() > rust.fired.len()
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_leave_a_task_scheduled_after_the_read() {
  rejects("stepBugLeavesUnseen", "bugLeavesUnseen", |model, rust| model.queued > rust.queued);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_file_a_task_behind_the_wheel() {
  // The slot of a task is not seen. The next step runs it.
  rejects("stepBugFilesBehind", "lockStep", |model, rust| model.fired.len() < rust.fired.len());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_move_an_overdue_task_to_the_next_tick() {
  // The model sleeps where the wheel still has a step to do. That step runs the overdue task, or moves over the
  // tick that the model has used up for the task.
  rejects("stepBugFilesNextTick", "lockStep", |model, rust| model.slept == 1 && rust.slept == 0);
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
