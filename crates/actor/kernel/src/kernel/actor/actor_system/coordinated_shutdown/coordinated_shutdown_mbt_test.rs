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

//! Replays `specs/coordinated_shutdown_tasks.qnt` against the coordinated
//! shutdown.
//!
//! The named runs come from `tests/coordinated_shutdown_tasks_traces.json`,
//! written by `scripts/quint_run_fixtures.py`, and run without the quint CLI:
//! each action of a run is applied to the shutdown and the state after it is
//! compared with the model's. `coordinated_shutdown_tasks_matches_quint_spec`
//! replays random traces through `quint-connect` (the quint job).
//!
//! The cancellation runs join the thread calling `cancel` before or after
//! draining the dispatcher that opens the phase. They compare the return
//! value, phase, and task status and invocation counts at each boundary.
//! Negative controls replay traces that disagree with the real shutdown.
//! Each run ends at the step the mutant changes, and the shutdown must differ
//! from the mutant there.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;
use std::io;
use std::sync::Mutex;
use std::thread;

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::super::CoordinatedShutdown;
use super::{settings, shutdown_with_executor, Completion, QueuedTaskExecutor, TestScheduler};
use crate::kernel::actor::actor_system::coordinated_shutdown::{CoordinatedShutdownFuture, Reason};
use crate::kernel::actor::scheduler::{Cancellable, TaskExecutor};
use crate::kernel::routing::TimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{pick_bool, pick_i64, run_mbt};

/// One virtual tick of the model.
const TICK: Duration = Duration::from_millis(100);

const PHASES: [&str; 3] = ["a", "b", "c"];

#[derive(Debug)]
struct FirstReason;

impl Reason for FirstReason {}

#[derive(Debug)]
struct SecondReason;

impl Reason for SecondReason {}

/// A step of a run in the fixture: the action of the run's `.then(...)`
/// chain and the model's state after it.
#[derive(Deserialize)]
struct FixtureStep {
  action: String,
  state: ShutdownState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Runs {
  run_ordered_phases_test: Vec<FixtureStep>,
  cancel_shutdown_tasks_test: Vec<FixtureStep>,
  cancel_across_threads_before_phase_opens_test: Vec<FixtureStep>,
  cancel_across_threads_after_phase_opens_test: Vec<FixtureStep>,
  register_and_cancel_while_running_test: Vec<FixtureStep>,
  run_from_phase_once_test: Vec<FixtureStep>,
  start_from_unknown_phase_test: Vec<FixtureStep>,
  continue_after_timeout_or_failure_test: Vec<FixtureStep>,
  abort_at_deadline_test: Vec<FixtureStep>,
  abort_on_failure_test: Vec<FixtureStep>,
  late_start_times_out_test: Vec<FixtureStep>,
  skip_disabled_phase_test: Vec<FixtureStep>,
  wake_queues_without_polling_test: Vec<FixtureStep>,
}

impl Runs {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the coordinated shutdown traces")
  }

  fn all(&self) -> [(&'static str, &[FixtureStep]); 13] {
    [
      ("runOrderedPhasesTest", self.run_ordered_phases_test.as_slice()),
      ("cancelShutdownTasksTest", self.cancel_shutdown_tasks_test.as_slice()),
      ("cancelAcrossThreadsBeforePhaseOpensTest", self.cancel_across_threads_before_phase_opens_test.as_slice()),
      ("cancelAcrossThreadsAfterPhaseOpensTest", self.cancel_across_threads_after_phase_opens_test.as_slice()),
      ("registerAndCancelWhileRunningTest", self.register_and_cancel_while_running_test.as_slice()),
      ("runFromPhaseOnceTest", self.run_from_phase_once_test.as_slice()),
      ("startFromUnknownPhaseTest", self.start_from_unknown_phase_test.as_slice()),
      ("continueAfterTimeoutOrFailureTest", self.continue_after_timeout_or_failure_test.as_slice()),
      ("abortAtDeadlineTest", self.abort_at_deadline_test.as_slice()),
      ("abortOnFailureTest", self.abort_on_failure_test.as_slice()),
      ("lateStartTimesOutTest", self.late_start_times_out_test.as_slice()),
      ("skipDisabledPhaseTest", self.skip_disabled_phase_test.as_slice()),
      ("wakeQueuesWithoutPollingTest", self.wake_queues_without_polling_test.as_slice()),
    ]
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Status {
  Unregistered,
  Pending,
  Cancelled,
  Running,
  RanTwice,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Incomplete,
  Succeeded,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum RunResult {
  Open,
  Done,
  TaskFailed,
  TimedOut,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Task {
  status: Status,
  outcome: Outcome,
}

/// The observable part of the model's state.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct ShutdownState {
  tasks: BTreeMap<i64, Task>,
  reason: i64,
  active: i64,
  result: RunResult,
  cancelled: bool,
  now: i64,
}

/// A shutdown with the phases a, b and c, and the tasks 1 to 6: 1 and 2 in a,
/// 3 and 4 in b, 5 and 6 in c. Each task ends when the driver completes it.
struct ShutdownDriver {
  shutdown: CoordinatedShutdown,
  scheduler: Arc<TestScheduler>,
  executor: Arc<QueuedTaskExecutor>,
  handles: BTreeMap<i64, Arc<dyn Cancellable>>,
  executions: Arc<Mutex<BTreeMap<i64, i64>>>,
  completions: BTreeMap<i64, Completion>,
  run: Option<CoordinatedShutdownFuture>,
  cancelled: bool,
  now: i64,
}

impl Default for ShutdownDriver {
  fn default() -> Self {
    Self::new(true, true)
  }
}

impl ShutdownDriver {
  fn new(enabled_b: bool, recover_b: bool) -> Self {
    let scheduler = Arc::new(TestScheduler::default());
    let executor = Arc::new(QueuedTaskExecutor::default());
    let (shutdown, _) = shutdown_with_executor(
      settings(enabled_b, recover_b, TICK * 2),
      &scheduler,
      Arc::clone(&executor) as Arc<dyn TaskExecutor>,
    );
    Self {
      shutdown,
      scheduler,
      executor,
      handles: BTreeMap::new(),
      executions: Arc::new(Mutex::new(BTreeMap::new())),
      completions: BTreeMap::new(),
      run: None,
      cancelled: false,
      now: 0,
    }
  }

  fn phase_of(id: i64) -> &'static str {
    PHASES[usize::try_from((id - 1) / 2).expect("a task of the model")]
  }

  fn register(&mut self, id: i64) {
    let completion = Completion::default();
    let future = completion.clone();
    let executions = Arc::clone(&self.executions);
    let handle = self
      .shutdown
      .add_cancellable_task(Self::phase_of(id), &format!("task-{id}"), move || {
        *executions.lock().unwrap().entry(id).or_default() += 1;
        future.future()
      })
      .expect("a task of a known phase");
    self.handles.insert(id, handle);
    self.completions.insert(id, completion);
  }

  fn cancel(&mut self, id: i64) {
    self.cancelled = self.handles[&id].cancel();
  }

  fn cancel_across_threads(&mut self, id: i64) {
    let handle = &self.handles[&id];
    self.cancelled = thread::scope(|scope| scope.spawn(|| handle.cancel()).join().expect("cancellation thread"));
  }

  fn start(&mut self, reason: i64, from: i64) {
    let from_phase = match from {
      | 1 => None,
      | 2 => Some("b"),
      | _ => Some("unknown"),
    };
    let run = match reason {
      | 1 => self.shutdown.run_from(FirstReason, from_phase),
      | _ => self.shutdown.run_from(SecondReason, from_phase),
    };
    self.run = Some(run);
  }

  /// Gives task `id` its result and wakes it while holding the future's
  /// lock. The outcome is recorded only when `drive` polls the future (#1229).
  fn complete(&mut self, id: i64, succeeded: bool) {
    let result = if succeeded { Ok(()) } else { Err(Box::from("the task failed")) };
    self.completions[&id].complete_under_lock(result);
  }

  fn tick(&mut self) {
    self.now += 1;
    self.scheduler.advance(TICK);
  }

  fn drive(&mut self) {
    self.executor.drain();
  }

  /// Takes one action of the model, written as the run writes it.
  fn apply(&mut self, action: &str) -> Result {
    let (name, arguments) = action.split_once('(').map_or((action, ""), |(name, rest)| (name, rest));
    let arguments: Vec<&str> =
      arguments.trim_end_matches(')').split(", ").filter(|argument| !argument.is_empty()).collect();
    let int = |index: usize| -> i64 { arguments[index].parse().expect("an integer argument") };
    let flag = |index: usize| arguments[index] == "true";
    match name {
      | "initWith" => *self = Self::new(flag(0), flag(1)),
      | "register" => self.register(int(0)),
      | "cancel" => self.cancel(int(0)),
      | "cancelAcrossThreads" => self.cancel_across_threads(int(0)),
      | "start" => self.start(int(0), int(1)),
      | "complete" => self.complete(int(0), flag(1)),
      | "tick" => self.tick(),
      | "drive" => self.drive(),
      | action => return Err(io::Error::other(format!("unknown shutdown action: {action}")).into()),
    }
    Ok(())
  }
}

/// The first step of `run` after which the shutdown differs from the model:
/// its index, the model's state and the shutdown's.
fn first_difference(run: &[FixtureStep]) -> Option<(usize, ShutdownState, ShutdownState)> {
  let mut driver = ShutdownDriver::default();
  for (index, step) in run.iter().enumerate() {
    driver.apply(&step.action).expect("an action of the model");
    let rust = ShutdownState::from_driver(&driver).expect("the state of the shutdown");
    if rust != step.state {
      return Some((index, step.state.clone(), rust));
    }
  }
  None
}

impl State<ShutdownDriver> for ShutdownState {
  fn from_driver(driver: &ShutdownDriver) -> Result<Self> {
    let executions = driver.executions.lock().unwrap().clone();
    let tasks = (1..=6)
      .map(|id| {
        let executions = executions.get(&id).copied().unwrap_or_default();
        let status = match driver.handles.get(&id) {
          | None => Status::Unregistered,
          | Some(handle) if handle.is_cancelled() => Status::Cancelled,
          | Some(_) if executions != 0 => Status::Running,
          | Some(_) => Status::Pending,
        };
        assert_eq!(executions, i64::from(status == Status::Running), "task {id} invocation count");
        let outcome = match driver.completions.get(&id).and_then(Completion::returned) {
          | None => Outcome::Incomplete,
          | Some(true) => Outcome::Succeeded,
          | Some(false) => Outcome::Failed,
        };
        (id, Task { status, outcome })
      })
      .collect();
    let reason = driver.shutdown.shutdown_reason().map_or(0, |reason| {
      let reason: &dyn Any = &*reason;
      if reason.is::<FirstReason>() {
        1
      } else {
        2
      }
    });
    let active = driver.shutdown.shared.driver.with(|state| {
      state.phase.as_ref().map_or(0, |phase| {
        let index = PHASES.iter().position(|name| *name == phase.name).expect("a phase of the model");
        i64::try_from(index).expect("three phases") + 1
      })
    });
    let result = match driver.run.as_ref().and_then(CoordinatedShutdownFuture::result) {
      | None => RunResult::Open,
      | Some(Ok(())) => RunResult::Done,
      | Some(Err(error)) if error.downcast_ref::<TimeoutException>().is_some() => RunResult::TimedOut,
      | Some(Err(_)) => RunResult::TaskFailed,
    };
    Ok(Self { tasks, reason, active, result, cancelled: driver.cancelled, now: driver.now })
  }
}

impl ReplayDriver for ShutdownDriver {
  type State = ShutdownState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["state"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.nondet_pick("enabledB").is_some() {
      *self = Self::new(pick_bool(step, "enabledB")?, pick_bool(step, "recoverB")?);
      return Ok(());
    }
    match step.action_taken() {
      | "register" => self.register(pick_i64(step, "id")?),
      | "cancelAcrossThreads" => self.cancel_across_threads(pick_i64(step, "id")?),
      | "start" => self.start(pick_i64(step, "reason")?, pick_i64(step, "from")?),
      | "complete" => self.complete(pick_i64(step, "id")?, pick_bool(step, "succeeded")?),
      | "tick" => self.tick(),
      | "drive" => self.drive(),
      | action => return Err(io::Error::other(format!("unknown shutdown action: {action}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ShutdownDriver {
  type State = ShutdownState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn coordinated_shutdown_tasks_matches_quint_spec() {
  run_mbt(
    "coordinated_shutdown_tasks_matches_quint_spec",
    "../../crates/actor/bundle/specs/interface/coordinated_shutdown_tasks_contract.qnt",
    None,
    "0x727",
    1_000,
    20,
    ShutdownDriver::default(),
  );
}

#[test]
fn coordinated_shutdown_replays_every_run_of_the_spec() {
  let runs = Runs::load(include_str!("../../../../../../bundle/tests/coordinated_shutdown_tasks_traces.json"));
  for (run, steps) in runs.all() {
    assert!(!steps.is_empty(), "{run} is in the fixture");
    assert_eq!(first_difference(steps), None, "{run}");
  }
}

#[test]
fn coordinated_shutdown_rejects_each_mutant_at_the_step_it_changes() {
  let cancelled_task_runs =
    include_str!("../../../../../../bundle/tests/coordinated_shutdown_tasks_cancelled_task_runs_traces.json");
  let mutants = [
    (cancelled_task_runs, "cancelShutdownTasksTest", "drive"),
    (cancelled_task_runs, "cancelAcrossThreadsBeforePhaseOpensTest", "drive"),
    (
      include_str!(
        "../../../../../../bundle/tests/coordinated_shutdown_tasks_cancel_reports_success_after_start_traces.json"
      ),
      "cancelAcrossThreadsAfterPhaseOpensTest",
      "cancelAcrossThreads(2)",
    ),
    (
      include_str!("../../../../../../bundle/tests/coordinated_shutdown_tasks_task_runs_twice_traces.json"),
      "cancelAcrossThreadsAfterPhaseOpensTest",
      "drive",
    ),
    (
      include_str!(
        "../../../../../../bundle/tests/coordinated_shutdown_tasks_late_registration_joins_phase_traces.json"
      ),
      "registerAndCancelWhileRunningTest",
      "register(2)",
    ),
    (
      include_str!("../../../../../../bundle/tests/coordinated_shutdown_tasks_timeout_ignores_recover_traces.json"),
      "abortAtDeadlineTest",
      "drive",
    ),
    (
      include_str!(
        "../../../../../../bundle/tests/coordinated_shutdown_tasks_next_phase_after_first_completion_traces.json"
      ),
      "runOrderedPhasesTest",
      "drive",
    ),
    (
      include_str!("../../../../../../bundle/tests/coordinated_shutdown_tasks_second_run_restarts_traces.json"),
      "runFromPhaseOnceTest",
      "start(1, 1)",
    ),
    (
      include_str!("../../../../../../bundle/tests/coordinated_shutdown_tasks_wake_polls_inline_traces.json"),
      "wakeQueuesWithoutPollingTest",
      "complete(1, true)",
    ),
  ];
  for (traces, run, at) in mutants {
    let runs = Runs::load(traces);
    let steps =
      runs.all().into_iter().find_map(|(name, steps)| (name == run).then_some(steps)).expect("the mutant's run");
    assert!(!steps.is_empty(), "{run} is in the mutant's fixture");
    let Some((index, model, rust)) = first_difference(steps) else {
      panic!("{run}: the shutdown follows the mutant");
    };
    // The last step is the one the mutant changes.
    assert_eq!(index, steps.len() - 1, "{run}: the shutdown differs from the mutant at another step");
    assert_eq!(steps[index].action, at, "{run}");
    assert!(mutant_changes_the_named_state(run, at, &model, &rust), "{run}: model {model:?}, Rust {rust:?}");
  }
}

fn mutant_changes_the_named_state(run: &str, at: &str, model: &ShutdownState, rust: &ShutdownState) -> bool {
  let task_status = |id| (model.tasks[&id].status, rust.tasks[&id].status);
  match run {
    | "cancelShutdownTasksTest" | "cancelAcrossThreadsBeforePhaseOpensTest" => {
      task_status(2) == (Status::Running, Status::Cancelled)
    },
    | "cancelAcrossThreadsAfterPhaseOpensTest" if at == "drive" => {
      task_status(2) == (Status::RanTwice, Status::Running) && (model.active, rust.active) == (1, 1)
    },
    | "cancelAcrossThreadsAfterPhaseOpensTest" => {
      (model.cancelled, rust.cancelled) == (true, false) && task_status(2) == (Status::Running, Status::Running)
    },
    | "registerAndCancelWhileRunningTest" => task_status(2) == (Status::Running, Status::Pending),
    | "abortAtDeadlineTest" => {
      (model.result, rust.result) == (RunResult::Open, RunResult::TimedOut)
        && task_status(5) == (Status::Running, Status::Pending)
    },
    | "runOrderedPhasesTest" => {
      (model.active, rust.active) == (3, 2) && task_status(5) == (Status::Running, Status::Pending)
    },
    | "runFromPhaseOnceTest" => (model.reason, rust.reason) == (1, 2),
    | "wakeQueuesWithoutPollingTest" => {
      (model.tasks[&1].outcome, rust.tasks[&1].outcome) == (Outcome::Succeeded, Outcome::Incomplete)
        && (model.active, rust.active) == (2, 1)
        && task_status(3) == (Status::Running, Status::Pending)
    },
    | other => panic!("unexpected mutant run {other}"),
  }
}
