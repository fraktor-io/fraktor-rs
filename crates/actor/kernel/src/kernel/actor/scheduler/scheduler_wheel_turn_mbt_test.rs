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

//! #3067: replays `crates/actor/kernel/specs/impl/scheduler_wheel_turn_impl.qnt` traces
//! on a real [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler)
//! that no thread moves, via `quint-connect`.
//!
//! `take(t)` calls `next_tick` on a thread of its own and returns once a task runs or
//! the step ends. Every task is held until `finish` lets it end. Until then it can step
//! the wheel itself (`driveInside`). `unwind` makes it fail, and its executor panics in the
//! report of that, so the step gives the tasks after it back. `call` and `fileCall`
//! hold a `schedule_once` between its clock read and the wheel lock. After every step the
//! replay compares the order in which the tasks have run, the one that runs, and what
//! the last step of each thread answered.
//!
//! The controls replay the spec's broken steps. A step runs no task beside another step
//! (`ran`), goes on for a drive that it turned away (`answers`), and runs overdue tasks in
//! the order of their ticks (`runs`), those of one tick at a time (`runs` after `finish`).
//! The rest of a step that unwound keeps its tick (`runs` of the next step).

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::mem;
use core::result::Result as StdResult;
use core::time::Duration;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::sync::Mutex as StdMutex;
use std::thread::{self, JoinHandle};

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use super::stale_clock_read_test::{PausedStep, PausingClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, LightArrayRevolverScheduler, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_all_rejected, dilated, pick_i64, rejected_as_named_with_start, ChannelBoundary};
use fraktor_actor_port::Clock;
use fraktor_actor_port::{scheduler::TickOutcome, ExecutionFailure};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/scheduler_wheel_turn_impl.qnt";
const SEED: &str = "0x3067";
const SAMPLES: usize = 200;
const STEPS: usize = 20;
const TICK: Duration = Duration::from_millis(10);
const GIVE_UP: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  #[serde(rename = "NoAnswer")]
  Absent,
  Advanced,
  Sleeps,
}

#[derive(Deserialize)]
struct Held {
  runs: i64,
}

#[derive(Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Turn {
  Free,
  HeldBy(Held),
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TurnState {
  /// One task ends in a step at most, so the sets of all steps give the order.
  ran: BTreeSet<i64>,
  /// The task that runs.
  #[serde(rename = "turn", deserialize_with = "running")]
  runs: Option<i64>,
  answers: BTreeMap<i64, Answer>,
}

fn running<'de, D: Deserializer<'de>>(deserializer: D) -> StdResult<Option<i64>, D::Error> {
  Turn::deserialize(deserializer).map(|turn| match turn {
    | Turn::Free => None,
    | Turn::HeldBy(held) => Some(held.runs),
  })
}

/// What a thread that steps the wheel tells the replay.
enum Event {
  Begins(i64),
  Answers(i64, TickOutcome),
  /// The task that runs has stepped the wheel.
  Drove(TickOutcome),
  Unwound,
}

/// What the replay tells the task that runs.
enum Order {
  End,
  Drive,
  Fail,
}

/// Runs a task inline, and panics in the report of one that failed.
struct UnwindingExecutor;

impl TaskExecutor for UnwindingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> StdResult<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure_with_cause(&self, _: Option<&str>, _: &'static str, _: Option<Box<dyn Any + Send>>) {
    panic!("the report of a failed task panics");
  }
}

struct World {
  clock: Arc<PausingClock>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  events: mpsc::Receiver<Event>,
  tell: mpsc::Sender<Event>,
  /// Tells the task that runs what to do.
  order: Option<mpsc::Sender<Order>>,
  orders: Arc<StdMutex<mpsc::Receiver<Order>>>,
  calls: BTreeMap<i64, PausedStep<()>>,
  steps: Vec<JoinHandle<()>>,
  scheduled: i64,
  ran: BTreeSet<i64>,
  runs: Option<i64>,
  answers: BTreeMap<i64, Answer>,
}

impl World {
  /// The spec starts with a wheel that has caught up with the clock.
  fn new() -> Self {
    let clock = Arc::new(PausingClock::new());
    let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(8);
    let installed = Some(Arc::clone(&clock) as Arc<dyn Clock>);
    let boundary = Arc::new(ChannelBoundary::new());
    let scheduler = Arc::new(LightArrayRevolverScheduler::new_with_clock(settings, boundary, None, installed));
    while scheduler.next_tick() == TickOutcome::Advanced {}
    let (tell, events) = mpsc::channel();
    let (order, orders) = mpsc::channel();
    Self {
      clock,
      scheduler,
      events,
      tell,
      order: Some(order),
      orders: Arc::new(StdMutex::new(orders)),
      calls: BTreeMap::new(),
      steps: Vec::new(),
      scheduled: 0,
      ran: BTreeSet::new(),
      runs: None,
      answers: BTreeMap::from([(1, Answer::Absent), (2, Answer::Absent)]),
    }
  }

  /// A task that tells the replay that it runs, and is held until the replay lets it
  /// end or is over.
  fn next_task(&mut self) -> Arc<dyn SchedulerTask> {
    self.scheduled += 1;
    let (id, tell, orders) = (self.scheduled, self.tell.clone(), Arc::clone(&self.orders));
    let scheduler = Arc::downgrade(&self.scheduler);
    Arc::new(FnSchedulerTask::new(move || {
      // Nobody listens any more once the replay of the trace is over.
      if tell.send(Event::Begins(id)).is_err() {
        return;
      }
      loop {
        let order = orders.lock().expect("lock the orders").recv();
        match order {
          | Ok(Order::Drive) => {
            let outcome = scheduler.upgrade().expect("the scheduler").next_tick();
            drop(tell.send(Event::Drove(outcome)));
          },
          | Ok(Order::Fail) => panic!("the task fails"),
          | Ok(Order::End) | Err(_) => return,
        }
      }
    }))
  }

  /// Waits until a task runs or the step ends.
  fn follow(&mut self) -> Result {
    let event = self.events.recv_timeout(dilated(GIVE_UP));
    match event.map_err(|_| io::Error::other("no task runs and no step ends"))? {
      | Event::Begins(id) => {
        if let Some(other) = self.runs.replace(id) {
          return Err(io::Error::other(format!("task {id} runs beside task {other}")).into());
        }
      },
      | Event::Answers(t, outcome) => {
        let answer = match outcome {
          | TickOutcome::Advanced => Answer::Advanced,
          | TickOutcome::Sleep(_) => Answer::Sleeps,
          | TickOutcome::Stopped => return Err(io::Error::other("the scheduler stopped").into()),
        };
        self.answers.insert(t, answer);
      },
      | Event::Drove(TickOutcome::Advanced) | Event::Unwound => {},
      | Event::Drove(outcome) => {
        return Err(io::Error::other(format!("a step inside a task answers {outcome:?}")).into());
      },
    }
    Ok(())
  }

  fn take(&mut self, t: i64) -> Result {
    let (scheduler, tell) = (Arc::clone(&self.scheduler), self.tell.clone());
    self.steps.push(thread::spawn(move || {
      let event = catch_unwind(AssertUnwindSafe(|| scheduler.next_tick()))
        .map_or(Event::Unwound, |outcome| Event::Answers(t, outcome));
      drop(tell.send(event));
    }));
    self.follow()
  }

  /// Ends the task that runs, or makes it fail.
  fn finish(&mut self, order: Order) -> Result {
    let Some(id) = self.runs.take() else {
      return Err(io::Error::other("no task runs").into());
    };
    self.ran.insert(id);
    self.tell_task(order)
  }

  fn tell_task(&mut self, order: Order) -> Result {
    let task = self.order.as_ref().ok_or_else(|| io::Error::other("the replay is over"))?;
    task.send(order).map_err(|_| io::Error::other("the task has ended"))?;
    self.follow()
  }

  fn call(&mut self, delay: i64) -> Result {
    let task = self.next_task();
    let delay = TICK * u32::try_from(delay)?;
    let call = PausedStep::start(&self.clock, &self.scheduler, 0, move |scheduler| {
      scheduler.schedule_once(delay, task, Arc::new(UnwindingExecutor)).expect("schedule a task");
    });
    self.calls.insert(self.scheduled, call);
    Ok(())
  }

  fn file_call(&mut self, id: i64) -> Result {
    let call = self.calls.remove(&id).ok_or_else(|| io::Error::other(format!("call {id} has not read the clock")))?;
    call.finish();
    Ok(())
  }

  fn book(&mut self) -> Result {
    let task = self.next_task();
    let now = self.clock.monotonic();
    let due = self.scheduler.due_time(now, now).map_err(|error| io::Error::other(format!("{error:?}")))?;
    self.scheduler.schedule_at(due, task, Arc::new(UnwindingExecutor)).expect("book a task");
    Ok(())
  }
}

impl Drop for World {
  /// Ends the held tasks and calls, so that no thread outlives the trace.
  fn drop(&mut self) {
    self.order = None;
    for (_, call) in mem::take(&mut self.calls) {
      call.finish();
    }
    for step in self.steps.drain(..) {
      drop(step.join());
    }
  }
}

#[derive(Default)]
struct TurnDriver {
  world: Option<World>,
}

impl State<TurnDriver> for TurnState {
  fn from_driver(driver: &TurnDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no scheduler before start"))?;
    Ok(Self { ran: world.ran.clone(), runs: world.runs, answers: world.answers.clone() })
  }
}

impl ReplayDriver for TurnDriver {
  type State = TurnState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if starts_a_trace(step) {
      self.world = Some(World::new());
      return Ok(());
    }
    let world = self.world.as_mut().ok_or_else(|| io::Error::other("no scheduler before start"))?;
    match step.action_taken() {
      | "elapse" => {
        world.clock.advance(TICK);
        Ok(())
      },
      | "call" => world.call(pick_i64(step, "delay")?),
      | "fileCall" => world.file_call(pick_i64(step, "id")?),
      | "book" => world.book(),
      | "take" | "bugStepsBeside" | "bugRunsInFilingOrder" | "bugRunsAllTicks" => world.take(pick_i64(step, "t")?),
      | "finish" | "bugForgets" => world.finish(Order::End),
      | "driveInside" => world.tell_task(Order::Drive),
      | "unwind" | "bugRestoresAtTheLastTick" => world.finish(Order::Fail),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TurnDriver {
  type State = TurnState;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn starts_a_trace(step: &dyn StepView) -> bool {
  step.action_taken() == "start"
}

fn replay<D>(step: &str, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: format!("scheduler_wheel_turn_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("scheduler_wheel_turn_impl")),
      init: Some(String::from("start")),
      step: Some(String::from(step)),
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
fn scheduler_wheel_turn_matches_quint_spec() {
  replay("step", TurnDriver::default()).unwrap_or_else(|error| panic!("{error:#}"));
}

fn rejects(step: &str, at: &str, differs: fn(&TurnState, &TurnState) -> bool) {
  let driver = TurnDriver::default();
  assert_all_rejected([rejected_as_named_with_start(
    step,
    driver,
    Some(at),
    differs,
    starts_a_trace,
    None,
    |observed| replay(step, observed),
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_step_the_wheel_beside_a_task_that_runs() {
  rejects("mutantStepStepsBeside", "bugStepsBeside", |model, rust| {
    model.ran.len() > rust.ran.len() && model.runs == rust.runs
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_sleep_although_a_drive_was_turned_away() {
  rejects("mutantStepForgets", "bugForgets", |model, rust| {
    model.ran == rust.ran
      && model.answers.iter().any(|(t, &answer)| answer == Answer::Sleeps && rust.answers[t] == Answer::Advanced)
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_run_overdue_tasks_in_the_order_of_their_calls() {
  rejects("mutantStepRunsInFilingOrder", "bugRunsInFilingOrder", |model, rust| {
    model.ran == rust.ran && model.runs.is_some() && rust.runs.is_some() && model.runs != rust.runs
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_run_the_overdue_tasks_of_all_ticks_in_one_step() {
  rejects("mutantStepRunsAllTicks", "finish", |model, rust| {
    model.ran == rust.ran && model.runs.is_some() && rust.runs.is_none()
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_move_the_rest_of_a_step_to_the_last_tick() {
  rejects("mutantStepRestoresAtTheLastTick", "take", |model, rust| {
    model.ran == rust.ran && model.runs == Some(3) && rust.runs == Some(2)
  });
}
