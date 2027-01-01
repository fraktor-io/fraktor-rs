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

//! Replays the walks of `../kernel/specs/interface/scheduler_zero_delay_failure_contract.qnt` on a
//! real `LightArrayRevolverScheduler` (#3040).
//!
//! The executor keeps each task until the walk runs it. It answers the schedule call as the walk
//! says: it takes the task, rejects it, or keeps it without a thread. The walk moves the clock.

use std::{
  any::Any,
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  io, mem,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::SchedulerSettings,
  scheduler::{Cancellable, FnSchedulerTask, LightArrayRevolverScheduler, ScheduleError, Scheduler, TaskExecutor},
};
use fraktor_actor_port::{
  scheduler::{SchedulerTick, TickOutcome},
  thread::NoThread,
  Clock, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/scheduler_zero_delay_failure_contract.qnt";
const SEED: &str = "0x3040";
const SAMPLES: usize = 60;
const STEPS: usize = 8;

const TICK: Duration = Duration::from_millis(10);
const PERIOD: Duration = Duration::from_millis(30);
/// More ticks than a period has, so a round that is booked comes within them.
const TICKS_OF_A_STEP: usize = 8;

type Task = Box<dyn FnOnce() + Send>;

/// The way in which the walk schedules its task.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Entry {
  Once,
  FixedDelay,
  FixedRate,
}

/// What the executor does with the task of the call.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Answer {
  #[default]
  Accepted,
  Rejected,
  WithoutThread,
}

/// What the schedule call gives its caller.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  #[default]
  NotCalled,
  Scheduled,
  TaskRefused,
  TaskKept,
  ShutDown,
}

impl Outcome {
  fn of(result: result::Result<Arc<dyn Cancellable>, ScheduleError>) -> Self {
    match result {
      | Ok(_) => Self::Scheduled,
      | Err(ScheduleError::TaskRefused(_)) => Self::TaskRefused,
      | Err(ScheduleError::TaskKeptWithoutThread(_)) => Self::TaskKept,
      | Err(ScheduleError::SchedulerShutDown(_)) => Self::ShutDown,
      | Err(error) => panic!("no call of a walk has a wrong delay: {error:?}"),
    }
  }
}

#[derive(Default)]
struct ManualExecutor {
  /// The answer to the next task. The executor takes every later one.
  answer: Mutex<Answer>,
  held: Mutex<VecDeque<Task>>,
  submissions: AtomicUsize,
  reports: AtomicUsize,
}

impl TaskExecutor for ManualExecutor {
  fn execute(&self, task: Task) -> result::Result<(), ExecutionFailure> {
    self.submissions.fetch_add(1, Ordering::SeqCst);
    let answer = mem::take(&mut *self.answer.lock().unwrap());
    if answer == Answer::Rejected {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    self.held.lock().unwrap().push_back(task);
    if answer == Answer::WithoutThread {
      return Err(NoThread::new("the walk has none".into()).into());
    }
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {
    self.reports.fetch_add(1, Ordering::SeqCst);
  }

  fn report_failure_with_cause(
    &self,
    _message: Option<&str>,
    _cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    self.reports.fetch_add(1, Ordering::SeqCst);
  }

  fn report_task_failure(
    &self,
    _message: Option<&str>,
    _cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    self.reports.fetch_add(1, Ordering::SeqCst);
  }
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// `State` of the model without its ghost, the entry, and the round that waits on the wheel. That
/// round shows itself once time passes.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  outcome: Outcome,
  is_held: bool,
  is_closed: bool,
  runs: usize,
  submissions: usize,
  reports: usize,
}

impl Seen {
  /// Returns the names of the fields that differ.
  fn differs_from(&self, other: &Self) -> Vec<&'static str> {
    [
      ("outcome", self.outcome == other.outcome),
      ("isHeld", self.is_held == other.is_held),
      ("isClosed", self.is_closed == other.is_closed),
      ("runs", self.runs == other.runs),
      ("submissions", self.submissions == other.submissions),
      ("reports", self.reports == other.reports),
    ]
    .into_iter()
    .filter_map(|(field, agrees)| (!agrees).then_some(field))
    .collect()
  }
}

#[derive(Deserialize)]
struct Traced {
  state: Seen,
}

struct World {
  entry: Entry,
  clock: Arc<ManualClock>,
  scheduler: LightArrayRevolverScheduler,
  executor: Arc<ManualExecutor>,
  runs: Arc<AtomicUsize>,
  outcome: Outcome,
}

impl World {
  fn new(entry: Entry) -> Self {
    let clock = Arc::new(ManualClock::default());
    let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), clock.clone());
    Self { entry, clock, scheduler, executor: Arc::default(), runs: Arc::default(), outcome: Outcome::NotCalled }
  }

  fn schedule(&mut self, given: Answer) {
    *self.executor.answer.lock().unwrap() = given;
    let runs = Arc::clone(&self.runs);
    let task = Arc::new(FnSchedulerTask::new(move || {
      runs.fetch_add(1, Ordering::SeqCst);
    }));
    let executor = self.executor.clone();
    self.outcome = Outcome::of(match self.entry {
      | Entry::Once => self.scheduler.schedule_once(Duration::ZERO, task, executor),
      | Entry::FixedDelay => self.scheduler.schedule_with_fixed_delay(Duration::ZERO, PERIOD, task, executor),
      | Entry::FixedRate => self.scheduler.schedule_at_fixed_rate(Duration::ZERO, PERIOD, task, executor),
    });
  }

  fn run_held(&self) {
    let task = self.executor.held.lock().unwrap().pop_front().expect("a task that the executor holds");
    task();
  }

  /// Lets more than a period go by, or stops at the round that comes before.
  fn pass_time(&self) {
    let before = self.executor.submissions.load(Ordering::SeqCst);
    for _ in 0..TICKS_OF_A_STEP {
      self.clock.0.fetch_add(TICK.as_nanos() as u64, Ordering::SeqCst);
      while matches!(SchedulerTick::next_tick(&self.scheduler), TickOutcome::Advanced) {}
      if self.executor.submissions.load(Ordering::SeqCst) != before {
        return;
      }
    }
  }

  fn seen(&self) -> Seen {
    let held = self.executor.held.lock().unwrap().len();
    assert!(held <= 1, "a task has one round at a time, but the executor holds {held}");
    Seen {
      outcome: self.outcome,
      is_held: held == 1,
      is_closed: self.scheduler.is_closed(),
      runs: self.runs.load(Ordering::SeqCst),
      submissions: self.executor.submissions.load(Ordering::SeqCst),
      reports: self.executor.reports.load(Ordering::SeqCst),
    }
  }
}

#[derive(Debug)]
struct Divergence {
  action: String,
  fields: Vec<&'static str>,
}

/// What the walks of one replay reached.
#[derive(Debug, Default)]
struct Walks {
  started: usize,
  action: String,
  /// The model and the scheduler went different ways, so the rest of this walk means nothing.
  diverged: bool,
  found: Vec<Divergence>,
  compared: BTreeSet<String>,
}

#[derive(Debug)]
enum Side {
  Model(Seen),
  Real(Seen, Entry, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Traced::deserialize(deserializer).map(|traced| Self::Model(traced.state))
  }
}

impl PartialEq for Side {
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, entry, walks)) = (self, other) else { return false };
    let mut walks = walks.borrow_mut();
    if walks.diverged {
      return true;
    }
    let reached = format!("{} {entry:?} {:?} {}", walks.action, real.outcome, real.runs);
    walks.compared.insert(reached);
    let fields = model.differs_from(real);
    if !fields.is_empty() {
      walks.diverged = true;
      let action = walks.action.clone();
      walks.found.push(Divergence { action, fields });
    }
    true
  }
}

impl Eq for Side {}

struct ZeroDelayDriver {
  world: World,
  walks: Rc<RefCell<Walks>>,
}

impl State<ZeroDelayDriver> for Side {
  fn from_driver(driver: &ZeroDelayDriver) -> Result<Self> {
    Ok(Self::Real(driver.world.seen(), driver.world.entry, Rc::clone(&driver.walks)))
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("no pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for ZeroDelayDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut walks = self.walks.borrow_mut();
    action.clone_into(&mut walks.action);
    if action == "init" || action == "initWith" {
      walks.started += 1;
      walks.diverged = false;
      self.world = World::new(pick(step, "entry")?);
      return Ok(());
    }
    if walks.diverged {
      return Ok(());
    }
    match action {
      | "schedule" => self.world.schedule(pick(step, "given")?),
      | "mutantRefusalIsHidden"
      | "mutantRefusalCountsAsKept"
      | "mutantFailureIsReported"
      | "mutantRefusedTaskIsBooked" => self.world.schedule(Answer::Rejected),
      | "mutantKeptCountsAsRefused" | "mutantKeptTaskIsDropped" => self.world.schedule(Answer::WithoutThread),
      | "runHeld" | "mutantKeptRepeatingTaskEnds" => self.world.run_held(),
      | "passTime" => self.world.pass_time(),
      | "close" => Scheduler::close(&self.world.scheduler)?,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ZeroDelayDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay(step: &str, mode: ReplayMode) -> Walks {
  let walks = Rc::<RefCell<Walks>>::default();
  let driver = ZeroDelayDriver { world: World::new(Entry::Once), walks: Rc::clone(&walks) };
  let config = Config {
    test_name: format!("scheduler_zero_delay_failure {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("scheduler_zero_delay_failure_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", mode);
  assert!(walks.found.is_empty(), "the scheduler left the model: {:#?}", walks.found.first());
  for entry in ["Once", "FixedDelay", "FixedRate"] {
    for reached in [
      format!("schedule {entry} Scheduled 0"),
      format!("schedule {entry} TaskRefused 0"),
      format!("schedule {entry} TaskKept 0"),
      format!("schedule {entry} ShutDown 0"),
      format!("passTime {entry} TaskRefused 0"),
      format!("runHeld {entry} TaskKept 1"),
      format!("passTime {entry} TaskKept 1"),
    ] {
      assert!(walks.compared.contains(&reached), "no walk reached `{reached}`: {:#?}", walks.compared);
    }
  }
}

/// The mutants of the model, the action at which the scheduler leaves each, and the fields that show
/// it. A wrong round on the wheel shows only once time passes.
const MUTANTS: [(&str, &str, &[&str]); 7] = [
  ("RefusalIsHidden", "mutantRefusalIsHidden", &["outcome"]),
  ("RefusalCountsAsKept", "mutantRefusalCountsAsKept", &["outcome"]),
  ("KeptCountsAsRefused", "mutantKeptCountsAsRefused", &["outcome"]),
  ("KeptTaskIsDropped", "mutantKeptTaskIsDropped", &["isHeld"]),
  ("FailureIsReported", "mutantFailureIsReported", &["reports"]),
  ("RefusedTaskIsBooked", "passTime", &["isHeld", "submissions"]),
  ("KeptRepeatingTaskEnds", "passTime", &["isHeld", "submissions"]),
];

fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (mutant, action, fields) in MUTANTS {
    let found = replay(&format!("mutantStep{mutant}"), mode).found;
    assert!(!found.is_empty(), "{mutant}: no walk left the model");
    for divergence in &found {
      assert_eq!(divergence.action, action, "{mutant}: the action at which the scheduler leaves the model");
      assert_eq!(divergence.fields, fields, "{mutant}: the fields that differ after `{action}`");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_zero_delay_failure_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn scheduler_zero_delay_failure_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn scheduler_zero_delay_failure_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn scheduler_zero_delay_failure_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
