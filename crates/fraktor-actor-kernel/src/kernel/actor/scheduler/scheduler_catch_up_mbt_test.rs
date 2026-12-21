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

//! #1710: replays `crates/fraktor-actor/specs/scheduler_catch_up.qnt` traces
//! (written by `tools/xtask/xtask/src/quint_fixtures.rs`) on a real
//! [`LightArrayRevolverScheduler`](super::super::LightArrayRevolverScheduler)
//! driven by a manual clock. `drive` is the turn of `run_one`
//! (`fire_due_tasks_in_turn`) and `runUntilIdle` the full catch-up of
//! `run_until_idle` (`fire_due_tasks`). After every step the replay compares
//! the clock, the wheel position, the number of queued tasks, the tasks that
//! ran and `is_catching_up` with the trace.

use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::time::Duration;

use serde::Deserialize;
use spin::Mutex;

use super::ManualClock;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler, TaskExecutor,
};
use crate::kernel::sync::Arc;
use fraktor_actor_kernel_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::Clock;

const TICK: Duration = Duration::from_millis(10);

/// A queued task of the trace. The replay schedules it from the action's
/// arguments and compares only the number of queued tasks.
#[derive(Deserialize)]
struct Queued {}

/// A task that ran, with the tick it ran at. The scheduler shows which tasks
/// ran and in what order; the tick is checked by the model's invariant.
#[derive(Deserialize)]
struct Ran {
  id: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  budget: i64,
  now: i64,
  wheel: i64,
  queue: Vec<Queued>,
  fired: Vec<Ran>,
  catching_up: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  budget_stops_and_the_next_turn_goes_on_test: Vec<Step>,
  no_budget_runs_to_the_clock_test: Option<Vec<Step>>,
  run_until_idle_ignores_the_budget_test: Option<Vec<Step>>,
  turn_at_the_budget_takes_the_queue_in_test: Option<Vec<Step>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DefaultTraces {
  no_budget_runs_to_the_clock_test: Vec<Step>,
}

/// What the replay compares after a step.
#[derive(PartialEq, Debug)]
struct Seen {
  now: i64,
  wheel: i64,
  queued: usize,
  fired: Vec<i64>,
  catching_up: bool,
}

impl Step {
  fn expected(&self) -> Seen {
    Seen {
      now: self.now,
      wheel: self.wheel,
      queued: self.queue.len(),
      fired: self.fired.iter().map(|ran| ran.id).collect(),
      catching_up: self.catching_up,
    }
  }
}

/// The first step at which the scheduler and the trace part.
#[derive(Debug)]
struct Diverged {
  index: usize,
  action: String,
  model: Seen,
  actual: Seen,
}

struct Harness {
  clock: Arc<ManualClock>,
  scheduler: LightArrayRevolverScheduler,
  executor: Arc<dyn TaskExecutor>,
  fired: Arc<Mutex<Vec<i64>>>,
}

fn ticks(count: i64) -> Duration {
  TICK * u32::try_from(count).expect("a tick count of the trace fits in u32")
}

fn arguments(action: &str) -> Vec<i64> {
  let inner = action.split_once('(').map_or("", |(_, rest)| rest.trim_end_matches(')'));
  inner.split(',').filter(|a| !a.trim().is_empty()).map(|a| a.trim().parse().expect("an integer argument")).collect()
}

impl Harness {
  fn new(budget: i64) -> Self {
    let clock = Arc::new(ManualClock::new(0));
    let mut settings = SchedulerSettings::new(TICK);
    if budget != 0 {
      let max_ticks = u64::try_from(budget).expect("a positive budget");
      settings = settings.with_catch_up_tick_budget(CatchUpTickBudget::new(max_ticks).expect("a positive budget"));
    }
    let scheduler = LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>);
    Self { clock, scheduler, executor: Arc::new(InlineTaskExecutor::new()), fired: Arc::new(Mutex::new(Vec::new())) }
  }

  fn apply(&self, action: &str) {
    let name = action.split('(').next().unwrap_or(action);
    match name {
      | "schedule" => {
        let [id, delay] = arguments(action)[..] else { panic!("schedule takes an id and a delay: {action}") };
        let fired = Arc::clone(&self.fired);
        let task = Arc::new(FnSchedulerTask::new(move || fired.lock().push(id)));
        self
          .scheduler
          .schedule_once(ticks(delay), task, Arc::clone(&self.executor))
          .expect("schedule a task of the trace");
      },
      | "elapse" => {
        let [count] = arguments(action)[..] else { panic!("elapse takes a tick count: {action}") };
        self.clock.advance(ticks(count));
      },
      | "drive" => self.scheduler.fire_due_tasks_in_turn(),
      | "runUntilIdle" => self.scheduler.fire_due_tasks(),
      | other => panic!("unknown action {other}"),
    }
  }

  fn seen(&self) -> Seen {
    let tick = TICK.as_nanos() as i64;
    let now_nanos = self.clock.monotonic().as_nanos() as i64;
    let inner = &self.scheduler.inner;
    // The wheel starts at 0 on this clock, so `sleep_time = total_tick * tick - now`.
    let wheel = (inner.wheel.with(|wheel| wheel.sleep_time_nanos(now_nanos)) + now_nanos) / tick;
    Seen {
      now: now_nanos / tick,
      wheel,
      queued: inner.queue.with(|queue| queue.len()),
      fired: self.fired.lock().clone(),
      catching_up: self.scheduler.is_catching_up(),
    }
  }
}

fn replay(steps: &[Step]) -> Option<Diverged> {
  let first = steps.first().expect("a trace has its initial state");
  assert!(first.action.starts_with("initWith("), "a trace starts with initWith: {}", first.action);
  let harness = Harness::new(first.budget);
  for (index, step) in steps.iter().enumerate() {
    if index > 0 {
      harness.apply(&step.action);
    }
    let actual = harness.seen();
    let model = step.expected();
    if actual != model {
      return Some(Diverged { index, action: step.action.clone(), model, actual });
    }
  }
  None
}

fn traces(source: &str) -> Traces {
  itf::from_str::<Traces>(source).expect("decode the scheduler catch-up traces")
}

#[test]
fn scheduler_catch_up_replays_on_the_scheduler() {
  let traces = traces(include_str!("../../../../../fraktor-actor/tests/scheduler_catch_up_traces.json"));
  let runs = [
    ("budgetStopsAndTheNextTurnGoesOnTest", Some(traces.budget_stops_and_the_next_turn_goes_on_test)),
    ("noBudgetRunsToTheClockTest", traces.no_budget_runs_to_the_clock_test),
    ("runUntilIdleIgnoresTheBudgetTest", traces.run_until_idle_ignores_the_budget_test),
    ("turnAtTheBudgetTakesTheQueueInTest", traces.turn_at_the_budget_takes_the_queue_in_test),
  ];
  for (name, steps) in runs {
    let steps = steps.unwrap_or_else(|| panic!("{name} is in the traces"));
    assert!(replay(&steps).is_none(), "{name}: {:?}", replay(&steps));
  }
}

fn rejected(source: &str) -> Diverged {
  replay(&traces(source).budget_stops_and_the_next_turn_goes_on_test).expect("the mutant diverges from the scheduler")
}

#[test]
fn scheduler_catch_up_rejects_each_mutant() {
  // The mutant steps every elapsed tick; the scheduler stops at the budget.
  let Diverged { index, action, model, actual } =
    rejected(include_str!("../../../../../fraktor-actor/tests/scheduler_catch_up_over_budget_traces.json"));
  assert_eq!((index, action.as_str()), (6, "drive"), "over_budget parts at the budgeted turn");
  assert_eq!((model.wheel, actual.wheel), (3, 2), "over_budget: the wheel moved past the budget");
  assert_eq!((model.fired, actual.fired), (vec![1, 2, 3], vec![1]), "over_budget: tasks past the budget ran");

  // The mutant moves two ticks per step.
  let Diverged { index, action, model, actual } =
    rejected(include_str!("../../../../../fraktor-actor/tests/scheduler_catch_up_drops_a_tick_traces.json"));
  assert_eq!((index, action.as_str()), (6, "drive"), "drops_a_tick parts at the budgeted turn");
  assert_eq!((model.wheel, actual.wheel), (3, 2), "drops_a_tick: one step skipped a tick");

  // Without a budget the mutant never steps; the scheduler steps to the clock in one turn.
  let default_stops = itf::from_str::<DefaultTraces>(include_str!(
    "../../../../../fraktor-actor/tests/scheduler_catch_up_default_stops_traces.json"
  ))
  .expect("decode the default-stops traces");
  let Diverged { index, action, model, actual } =
    replay(&default_stops.no_budget_runs_to_the_clock_test).expect("the mutant diverges from the scheduler");
  assert_eq!((index, action.as_str()), (6, "drive"), "default_stops parts at the turn after the jump");
  assert_eq!((model.wheel, actual.wheel), (1, 3), "default_stops: the unbudgeted wheel did not move");
  assert_eq!((model.fired, actual.fired), (vec![], vec![1, 2, 3]), "default_stops: no task ran");
}
