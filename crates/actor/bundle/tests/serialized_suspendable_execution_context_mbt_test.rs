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

//! Replays the walks of
//! `../kernel/specs/interface/serialized_suspendable_execution_context_contract.qnt` on a real
//! `SerializedSuspendableExecutionContext` (#69, #3040).
//!
//! The underlying context keeps each sweep until the walk runs it. It answers each submission as the
//! walk says: it takes the sweep, rejects it, or keeps it without a thread.

use std::{
  any::{self, Any},
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  env, io,
  num::NonZeroUsize,
  ops::Range,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{
  actor::scheduler::TaskExecutor, execution_context::SerializedSuspendableExecutionContext,
};
use fraktor_actor_port::{thread::NoThread, ExecutionFailure, RejectedExecution, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/serialized_suspendable_execution_context_contract.qnt";
const SEED: &str = "0x3040";
const SAMPLES: usize = 60;
const STEPS: usize = 12;

type Task = Box<dyn FnOnce() + Send>;

/// What the context does with a sweep, and what a call then gives its caller.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Answer {
  #[default]
  Accepted,
  Rejected,
  WithoutThread,
}

impl Answer {
  fn of(result: result::Result<(), ExecutionFailure>) -> Self {
    match result {
      | Ok(()) => Self::Accepted,
      | Err(ExecutionFailure::Rejected(_)) => Self::Rejected,
      | Err(ExecutionFailure::NoThread(_)) => Self::WithoutThread,
    }
  }
}

/// The underlying context.
#[derive(Default)]
struct ManualContext {
  answer: Mutex<Answer>,
  sweeps: Mutex<VecDeque<Task>>,
  submissions: AtomicUsize,
  reports: Mutex<Vec<Answer>>,
}

impl TaskExecutor for ManualContext {
  fn execute(&self, sweep: Task) -> result::Result<(), ExecutionFailure> {
    self.submissions.fetch_add(1, Ordering::SeqCst);
    let answer = *self.answer.lock().unwrap();
    if answer == Answer::Rejected {
      return Err(RejectedExecution::new(Runnable::from_boxed(sweep)).into());
    }
    self.sweeps.lock().unwrap().push_back(sweep);
    if answer == Answer::WithoutThread {
      return Err(NoThread::new("the walk has none".into()).into());
    }
    Ok(())
  }

  fn report_task_failure(&self, message: Option<&str>, cause_type: &'static str, _cause: Option<Box<dyn Any + Send>>) {
    let failure = if cause_type == any::type_name::<RejectedExecution>() {
      Answer::Rejected
    } else if cause_type == any::type_name::<NoThread>() {
      Answer::WithoutThread
    } else {
      panic!("no task of a walk fails: {cause_type}, {message:?}")
    };
    self.reports.lock().unwrap().push(failure);
  }
}

/// `State` of the model without its counter of the tasks.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  throughput: usize,
  queued: Vec<ModelTask>,
  is_on: bool,
  is_suspended: bool,
  pending: usize,
  submissions: usize,
  ran: Vec<usize>,
  answer: Answer,
  report: Answer,
  is_lost: bool,
  is_told: bool,
  last_sweep: Vec<ModelTask>,
  swept_suspended: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct ModelTask {
  id: usize,
}

#[derive(Deserialize)]
struct Traced {
  state: ModelState,
}

/// What the real context shows after a step.
#[derive(Debug)]
struct Seen {
  throughput: usize,
  size: usize,
  is_empty: bool,
  state: String,
  pending: usize,
  submissions: usize,
  ran: Vec<usize>,
  answer: Answer,
  reports: Vec<Answer>,
  is_told: bool,
  last_sweep: Vec<usize>,
  swept_suspended: bool,
}

/// Returns the first part of the state that differs.
fn first_differing_field(model: &ModelState, real: &Seen) -> Option<&'static str> {
  let state = match (model.is_on, model.is_suspended) {
    | (false, false) => "Off",
    | (true, false) => "On",
    | (false, true) => "Off & Suspended",
    | (true, true) => "On & Suspended",
  };
  let reports: &[Answer] = if model.report == Answer::Accepted { &[] } else { &[model.report] };
  [
    ("answer", model.answer == real.answer),
    ("report", reports == real.reports),
    ("ran", model.ran == real.ran),
    ("queued", model.queued.len() == real.size && model.queued.is_empty() == real.is_empty),
    ("state", state == real.state),
    ("pending", model.pending == real.pending),
    ("submissions", model.submissions == real.submissions),
    ("throughput", model.throughput == real.throughput),
    // `On` without a sweep that would clear it.
    ("isLost", model.is_lost == (real.state.starts_with("On") && real.pending == 0)),
    ("isTold", model.is_told == real.is_told),
    ("lastSweep", model.last_sweep.iter().map(|task| task.id).eq(real.last_sweep.iter().copied())),
    ("sweptSuspended", model.swept_suspended == real.swept_suspended),
  ]
  .into_iter()
  .find_map(|(field, agrees)| (!agrees).then_some(field))
}

#[derive(Debug)]
struct Divergence {
  action: String,
  field: &'static str,
}

/// What the walks of one replay reached.
#[derive(Debug, Default)]
struct Walks {
  action: String,
  given: Answer,
  /// The model and the context went different ways, so the rest of this walk means nothing.
  diverged: bool,
  found: Vec<Divergence>,
  compared: BTreeSet<String>,
}

impl Walks {
  fn starts(&mut self, action: &str, given: Answer) {
    self.action = action.to_owned();
    self.given = given;
  }

  fn compare(&mut self, model: &ModelState, real: &Seen) {
    if self.diverged {
      return;
    }
    self.compared.insert(format!("{} {:?}", self.action, self.given));
    if let Some(field) = first_differing_field(model, real) {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), field });
    }
  }
}

#[derive(Debug)]
enum Side {
  Model(ModelState),
  Real(Seen, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Traced::deserialize(deserializer).map(|traced| Self::Model(traced.state))
  }
}

impl PartialEq for Side {
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    walks.borrow_mut().compare(model, real);
    true
  }
}

impl Eq for Side {}

struct World {
  throughput: usize,
  context: Arc<ManualContext>,
  serialized: SerializedSuspendableExecutionContext,
  ran: Arc<Mutex<Vec<usize>>>,
  next_id: usize,
  answer: Answer,
  /// Whether a caller or the context heard of a rejection.
  is_told: bool,
  /// How many tasks had run when the last sweep began, and when it ended.
  last_sweep: Range<usize>,
  swept_suspended: bool,
}

impl World {
  fn new(throughput: usize) -> Self {
    let context = Arc::new(ManualContext::default());
    let limit = NonZeroUsize::new(throughput).expect("a positive throughput");
    let serialized = SerializedSuspendableExecutionContext::new(limit, context.clone());
    Self {
      throughput,
      context,
      serialized,
      ran: Arc::default(),
      next_id: 0,
      answer: Answer::Accepted,
      is_told: false,
      last_sweep: 0..0,
      swept_suspended: false,
    }
  }

  fn answered(&mut self, result: result::Result<(), ExecutionFailure>) {
    self.answer = Answer::of(result);
    self.is_told |= self.answer == Answer::Rejected;
  }

  fn execute(&mut self, suspends: bool) {
    let (id, ran, serialized) = (self.next_id, Arc::clone(&self.ran), self.serialized.clone());
    self.next_id += 1;
    let result = self.serialized.execute(Box::new(move || {
      ran.lock().unwrap().push(id);
      if suspends {
        serialized.suspend();
      }
    }));
    self.answered(result);
  }

  fn resume(&mut self) {
    let result = self.serialized.resume();
    self.answered(result);
  }

  fn sweep(&mut self) {
    self.swept_suspended = self.serialized.to_string().ends_with("Suspended");
    let before = self.ran.lock().unwrap().len();
    self.context.reports.lock().unwrap().clear();
    let sweep = self.context.sweeps.lock().unwrap().pop_front().expect("a submitted sweep");
    sweep();
    self.last_sweep = before..self.ran.lock().unwrap().len();
    self.is_told |= self.context.reports.lock().unwrap().contains(&Answer::Rejected);
  }

  fn seen(&self) -> Seen {
    let ran = self.ran.lock().unwrap().clone();
    Seen {
      throughput: self.throughput,
      size: self.serialized.size(),
      is_empty: self.serialized.is_empty(),
      state: self.serialized.to_string(),
      pending: self.context.sweeps.lock().unwrap().len(),
      submissions: self.context.submissions.load(Ordering::SeqCst),
      last_sweep: ran[self.last_sweep.clone()].to_vec(),
      ran,
      answer: self.answer,
      reports: self.context.reports.lock().unwrap().clone(),
      is_told: self.is_told,
      swept_suspended: self.swept_suspended,
    }
  }
}

struct SerializedDriver {
  world: World,
  walks: Rc<RefCell<Walks>>,
}

impl State<SerializedDriver> for Side {
  fn from_driver(driver: &SerializedDriver) -> Result<Self> {
    Ok(Self::Real(driver.world.seen(), Rc::clone(&driver.walks)))
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("no pick `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl ReplayDriver for SerializedDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" || action == "initWith" {
      self.walks.borrow_mut().starts(action, Answer::Accepted);
      self.walks.borrow_mut().diverged = false;
      self.world = World::new(pick(step, "throughput")?);
      return Ok(());
    }
    if self.walks.borrow().diverged {
      return Ok(());
    }
    let given = match action {
      | "execute" | "resume" | "sweep" => pick(step, "given")?,
      | "mutantRejectionClearsOn"
      | "mutantRejectionDropsTheTask"
      | "mutantRejectionIsHidden"
      | "mutantSweepRejectionIsHidden" => Answer::Rejected,
      | "mutantKeptSweepIsLost" => Answer::WithoutThread,
      | _ => Answer::Accepted,
    };
    *self.world.context.answer.lock().unwrap() = given;
    self.walks.borrow_mut().starts(action, given);
    match action {
      | "execute" => self.world.execute(pick(step, "suspends")?),
      | "mutantRejectionClearsOn"
      | "mutantRejectionDropsTheTask"
      | "mutantRejectionIsHidden"
      | "mutantKeptSweepIsLost" => self.world.execute(false),
      | "suspend" => self.world.serialized.suspend(),
      | "resume" => self.world.resume(),
      | "sweep"
      | "mutantSweepIgnoresThroughput"
      | "mutantSweepRunsWhileSuspended"
      | "mutantSweepDoesNotResubmit"
      | "mutantSweepRejectionIsHidden" => self.world.sweep(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SerializedDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay(step: &str) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let walks = Rc::<RefCell<Walks>>::default();
  let driver = SerializedDriver { world: World::new(1), walks: Rc::clone(&walks) };
  let config = Config {
    test_name: format!("serialized_suspendable_execution_context {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("serialized_suspendable_execution_context_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  walks.take()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn serialized_suspendable_execution_context_mbt() {
  let mut compared = BTreeSet::new();
  for step in ["step", "crowdedStep"] {
    let walks = replay(step);
    assert!(walks.found.is_empty(), "{step}: the context diverged from the model: {:#?}", walks.found.first());
    compared.extend(walks.compared);
  }
  for call in ["execute", "resume", "sweep"] {
    for given in [Answer::Accepted, Answer::Rejected, Answer::WithoutThread] {
      let step = format!("{call} {given:?}");
      assert!(compared.contains(&step), "no walk reached `{step}`: {compared:?}");
    }
  }
}

/// The mutants of the model, and the part of the state that shows each.
const MUTANTS: [(&str, &str); 8] = [
  ("SweepIgnoresThroughput", "ran"),
  ("SweepRunsWhileSuspended", "ran"),
  ("SweepDoesNotResubmit", "state"),
  ("RejectionClearsOn", "state"),
  ("RejectionDropsTheTask", "queued"),
  ("RejectionIsHidden", "answer"),
  ("SweepRejectionIsHidden", "report"),
  ("KeptSweepIsLost", "pending"),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn serialized_suspendable_execution_context_mbt_rejects_each_mutant() {
  for (mutant, field) in MUTANTS {
    let action = format!("mutant{mutant}");
    let found = replay(&format!("mutantStep{mutant}")).found;
    assert!(!found.is_empty(), "{action}: mutant was not rejected");
    for divergence in &found {
      assert_eq!(
        (divergence.action.as_str(), divergence.field),
        (action.as_str(), field),
        "{action}: expected divergence in `{field}`, got ({}, {})",
        divergence.action,
        divergence.field
      );
    }
  }
}
