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

//! Replays `crates/actor/kernel/specs/boundary/execution_context_refusal_boundary.qnt` on a real
//! [`ExecutionContextExecutor`]: a given execution context rejects the tasks of a caller, or keeps
//! them without a thread (#3040).
//!
//! The caller is a thread of its own. It stops when the context is asked to take a task and when it
//! is inside of one, and goes on as the walk says. So the walk sees what a task from inside looks
//! like after its own call has returned and before the context gets it.
//!
//! | spec | the caller |
//! |---|---|
//! | `callFromOutside` | calls `execute` with a new task |
//! | `takeTask`, `refuse`, `keepWithoutThread` | the context runs the task in place, returns it, or keeps it |
//! | `submitFromInside` | the task that runs submits another one |
//! | `leaveTask` | the task that runs is over |
//! | `runKept` | another thread runs the task that the context has kept longest |

use alloc::boxed::Box;
use alloc::collections::{BTreeSet, VecDeque};
use alloc::format;
use alloc::rc::Rc;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::Any;
use core::cell::RefCell;
use core::mem;
use core::time::Duration;
use std::io;
use std::sync::{mpsc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};

use fraktor_actor_port::{thread::NoThread, DispatcherExecutor, ExecutionFailure, RejectedExecution, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as MbtResult, State, Step};
use serde::Deserialize;

use super::super::ExecutionContextExecutor;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{assert_all_rejected, dilated, rejected_as_named};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/execution_context_refusal_boundary.qnt";
const SEED: &str = "0x30402";
const SAMPLES: usize = 80;
const STEPS: usize = 12;
/// How long the caller gets to come to its next stop. No outcome is decided by it.
const HUNG: Duration = Duration::from_secs(30);

/// Where the caller is.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Place {
  #[default]
  Outside,
  Asked,
  Inside,
}

/// What the last outermost call gave its caller.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  #[default]
  NotCalled,
  Open,
  Taken,
  Refused,
  Threadless,
}

/// `State` of the model without its ghosts.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  place: Place,
  outcome: Outcome,
  is_listed: bool,
  /// The number of the task that the caller is inside of.
  running: usize,
  waiting: usize,
  submitted: usize,
  offers: usize,
  ran: usize,
  gone: usize,
  kept: usize,
  rejected_reports: usize,
  threadless_reports: usize,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Seen {
  state: Observed,
}

/// What the walk tells the caller at a stop.
#[derive(Clone, Copy, Debug)]
enum Order {
  Call,
  Take,
  Refuse,
  Keep,
  Submit,
  Leave,
  /// The walk is over. A task at hand runs, and the thread of the caller ends.
  End,
}

/// The execution context that was given, with what the walk can see of it and of the caller.
struct Context {
  orders: Mutex<mpsc::Receiver<Order>>,
  stops: Mutex<mpsc::Sender<Place>>,
  kept: Mutex<VecDeque<Box<dyn FnOnce() + Send>>>,
  seen: Mutex<Observed>,
}

impl Context {
  fn note<R>(&self, change: impl FnOnce(&mut Observed) -> R) -> R {
    change(&mut self.seen.lock().unwrap_or_else(PoisonError::into_inner))
  }

  /// The caller stops at `place` until the walk says how it goes on.
  fn stop_at(&self, place: Place) -> Order {
    match self.stops.lock().unwrap().send(place) {
      | Ok(()) | Err(_) => {},
    }
    self.orders.lock().unwrap().recv().unwrap_or(Order::End)
  }
}

impl TaskExecutor for Context {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.note(|seen| seen.offers += 1);
    match self.stop_at(Place::Asked) {
      | Order::Refuse => Err(RejectedExecution::new(Runnable::from_boxed(task)).into()),
      | Order::Keep => {
        self.kept.lock().unwrap().push_back(task);
        Err(NoThread::new("the walk has none".into()).into())
      },
      | _ => {
        task();
        Ok(())
      },
    }
  }

  fn report_failure_with_cause(
    &self,
    _message: Option<&str>,
    _cause_type: &'static str,
    cause: Option<Box<dyn Any + Send>>,
  ) {
    let cause = cause.expect("the failure comes with its value");
    self.note(|seen| match (cause.is::<RejectedExecution>(), cause.is::<NoThread>()) {
      | (true, false) => seen.rejected_reports += 1,
      | (false, true) => seen.threadless_reports += 1,
      | _ => panic!("the context fails in no other way"),
    });
  }
}

/// One task. It counts as gone when it is dropped before it ran.
struct Task {
  number: usize,
  caller: Caller,
  has_run: bool,
}

impl Task {
  fn run(mut self) {
    self.has_run = true;
    let context = Arc::clone(&self.caller.context);
    context.note(|seen| seen.ran += 1);
    if thread::current().id() != self.caller.thread {
      return;
    }
    let outer = context.note(|seen| mem::replace(&mut seen.running, self.number));
    while matches!(context.stop_at(Place::Inside), Order::Submit) {
      self.caller.submit().expect("a call from inside has no failure to return");
    }
    context.note(|seen| seen.running = outer);
  }
}

impl Drop for Task {
  fn drop(&mut self) {
    if !self.has_run {
      self.caller.context.note(|seen| seen.gone += 1);
    }
  }
}

#[derive(Clone)]
struct Caller {
  context: Arc<Context>,
  executor: ExecutionContextExecutor,
  thread: thread::ThreadId,
}

impl Caller {
  fn submit(&self) -> Result<(), ExecutionFailure> {
    let number = self.context.note(|seen| {
      seen.submitted += 1;
      seen.submitted
    });
    let task = Task { number, caller: self.clone(), has_run: false };
    self.executor.execute(Runnable::new(move || task.run()))
  }

  /// Makes one outermost call after the other, until the walk is over.
  fn live(&self) {
    while matches!(self.context.stop_at(Place::Outside), Order::Call) {
      self.context.note(|seen| seen.outcome = Outcome::Open);
      let outcome = match self.submit() {
        | Ok(()) => Outcome::Taken,
        | Err(ExecutionFailure::Rejected(refused)) => {
          drop(refused.into_task());
          Outcome::Refused
        },
        | Err(ExecutionFailure::NoThread(_)) => Outcome::Threadless,
      };
      self.context.note(|seen| seen.outcome = outcome);
    }
  }
}

/// One walk: the caller, its executor, and the context.
struct Walk {
  context: Arc<Context>,
  executor: ExecutionContextExecutor,
  orders: mpsc::Sender<Order>,
  stops: mpsc::Receiver<Place>,
  thread: Option<JoinHandle<()>>,
}

impl Walk {
  fn new() -> MbtResult<Self> {
    let (orders, received) = mpsc::channel();
    let (stopped, stops) = mpsc::channel();
    let context = Arc::new(Context {
      orders: Mutex::new(received),
      stops: Mutex::new(stopped),
      kept: Mutex::default(),
      seen: Mutex::default(),
    });
    let executor = ExecutionContextExecutor::new(Arc::clone(&context) as Arc<dyn TaskExecutor>, &SpinLockFactory);
    let (shared, own) = (Arc::clone(&context), executor.clone());
    let thread = thread::spawn(move || {
      Caller { context: shared, executor: own, thread: thread::current().id() }.live();
    });
    let walk = Self { context, executor, orders, stops, thread: Some(thread) };
    walk.wait_for_stop()?;
    Ok(walk)
  }

  fn wait_for_stop(&self) -> MbtResult {
    let place = self.stops.recv_timeout(dilated(HUNG))?;
    self.context.note(|seen| seen.place = place);
    Ok(())
  }

  fn tell(&self, order: Order) -> MbtResult {
    self.orders.send(order)?;
    self.wait_for_stop()
  }

  /// Runs what the context has kept longest, on a thread that is not the caller's.
  fn run_kept(&self) -> MbtResult {
    let task = self.context.kept.lock().unwrap().pop_front();
    task.ok_or_else(|| io::Error::other("the context has kept no task"))?();
    Ok(())
  }

  fn observed(&self) -> Observed {
    let (listed, waiting) = self
      .executor
      .handing
      .callers
      .with(|callers| (callers.len(), callers.iter().map(|(_, waiting)| waiting.len()).sum::<usize>()));
    assert!(listed <= 1, "one caller is listed once, and not {listed} times");
    let kept = self.context.kept.lock().unwrap().len();
    self.context.note(|seen| Observed { is_listed: listed == 1, waiting, kept, ..seen.clone() })
  }
}

impl Drop for Walk {
  /// The caller finishes what it is in, and the context lets go of the tasks that hold it.
  fn drop(&mut self) {
    drop(mem::replace(&mut self.orders, mpsc::channel().0));
    if let Some(thread) = self.thread.take() {
      let ended = thread.join();
      assert!(ended.is_ok() || thread::panicking(), "the caller panicked");
    }
    let kept = mem::take(&mut *self.context.kept.lock().unwrap_or_else(PoisonError::into_inner));
    drop(kept);
  }
}

#[derive(Default)]
struct RefusalDriver {
  walk: Option<Walk>,
  /// The actions of the walks, each with how the caller stood before it and stands behind it.
  reached: Rc<RefCell<BTreeSet<String>>>,
}

impl RefusalDriver {
  fn walk(&self) -> MbtResult<&Walk> {
    Ok(self.walk.as_ref().ok_or_else(|| io::Error::other("the walk begins with `init`"))?)
  }
}

impl State<RefusalDriver> for Seen {
  fn from_driver(driver: &RefusalDriver) -> MbtResult<Self> {
    Ok(Self { state: driver.walk()?.observed() })
  }
}

impl ReplayDriver for RefusalDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    let action = step.action_taken();
    if action == "init" {
      drop(self.walk.take());
      self.walk = Some(Walk::new()?);
      return Ok(());
    }
    let walk = self.walk()?;
    let before = walk.observed();
    match action {
      | "callFromOutside" => walk.tell(Order::Call)?,
      | "takeTask" => walk.tell(Order::Take)?,
      | "submitFromInside" => walk.tell(Order::Submit)?,
      | "leaveTask" => walk.tell(Order::Leave)?,
      | "refuse"
      | "mutantWaitingRefusalIsNotRetried"
      | "mutantWaitingRefusalIsHidden"
      | "mutantLateRefusalIsReturned"
      | "mutantCallerStaysListed"
      | "mutantOwnRefusalIsRetried" => walk.tell(Order::Refuse)?,
      | "keepWithoutThread" | "mutantKeptTaskIsRetried" | "mutantKeptTaskIsHidden" | "mutantKeptTaskIsDropped" => {
        walk.tell(Order::Keep)?;
      },
      | "runKept" => walk.run_kept()?,
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    let after = walk.observed();
    let told = (after.rejected_reports - before.rejected_reports, after.threadless_reports - before.threadless_reports);
    self.reached.borrow_mut().insert(format!("{action} {:?} {:?} {told:?}", after.place, after.outcome));
    Ok(())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RefusalDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

/// Plays the walks of the model that take `step`.
fn replay<D>(step: &str, driver: D, mode: ReplayMode) -> MbtResult
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let gen_config = RunConfig {
    spec: SPEC.to_string(),
    main: Some(String::from("execution_context_refusal_boundary")),
    init: Some(String::from("init")),
    step: Some(step.to_string()),
    max_samples: Some(SAMPLES),
    max_steps: Some(STEPS),
    seed: SEED.to_string(),
  };
  let config = Config { test_name: format!("execution_context_refusal {step}"), gen_config };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

/// What a failure of the context leads to: the action, where the caller stands behind it, what its
/// outermost call gave, and the reports of a refusal and of a missing thread.
const REACHED: [&str; 9] = [
  "refuse Outside Refused (0, 0)",
  "refuse Asked Open (0, 0)",
  "refuse Asked Open (1, 0)",
  "refuse Outside Taken (1, 0)",
  "keepWithoutThread Outside Threadless (0, 0)",
  "keepWithoutThread Asked Open (0, 1)",
  "keepWithoutThread Outside Taken (0, 1)",
  "runKept Outside Threadless (0, 0)",
  "runKept Outside Taken (0, 0)",
];

fn matches_the_model(mode: ReplayMode) {
  let driver = RefusalDriver::default();
  let reached = Rc::clone(&driver.reached);
  let outcome = replay("step", driver, mode);
  assert!(outcome.is_ok(), "the executor leaves the model: {:#}", outcome.unwrap_err());
  let reached = reached.borrow();
  let missing: Vec<_> = REACHED.iter().filter(|wanted| !reached.contains(**wanted)).collect();
  assert!(missing.is_empty(), "no walk reached {missing:?}: {reached:#?}");
}

/// Whether the executor differs from the model as `corrected` turns the state of the mutant into its
/// own, and so in nothing else.
fn differs_by(model: &Seen, executor: &Seen, corrected: impl FnOnce(&mut Observed)) -> bool {
  let mut state = model.state.clone();
  corrected(&mut state);
  model != executor && state == executor.state
}

type Differs = fn(&Seen, &Seen) -> bool;

/// The broken versions of the model, each with what the executor does instead at that action.
const MUTANTS: [(&str, Differs); 8] = [
  ("WaitingRefusalIsNotRetried", |model, executor| {
    // The mutant drops the task and goes on to the next one, if there is one.
    let had_next = usize::from(model.state.place == Place::Asked);
    differs_by(model, executor, |state| {
      state.rejected_reports = state.rejected_reports.wrapping_sub(1);
      state.gone = state.gone.wrapping_sub(1);
      state.waiting += had_next;
      state.offers += 1 - had_next;
      (state.place, state.outcome, state.is_listed) = (Place::Asked, Outcome::Open, true);
    })
  }),
  ("WaitingRefusalIsHidden", |model, executor| differs_by(model, executor, |state| state.rejected_reports += 1)),
  ("LateRefusalIsReturned", |model, executor| {
    model.state.outcome == Outcome::Refused && differs_by(model, executor, |state| state.outcome = Outcome::Taken)
  }),
  ("KeptTaskIsRetried", |model, executor| {
    // The executor reports the kept task, and goes on to the next one, if there is one.
    let has_next = usize::from(executor.state.place == Place::Asked);
    differs_by(model, executor, |state| {
      state.kept += 1;
      state.threadless_reports += 1;
      state.waiting = state.waiting.wrapping_sub(has_next);
      if has_next == 0 {
        state.offers = state.offers.wrapping_sub(1);
        (state.place, state.outcome, state.is_listed) = (Place::Outside, Outcome::Taken, false);
      }
    })
  }),
  ("KeptTaskIsHidden", |model, executor| differs_by(model, executor, |state| state.threadless_reports += 1)),
  ("KeptTaskIsDropped", |model, executor| differs_by(model, executor, |state| state.kept += 1)),
  ("CallerStaysListed", |model, executor| {
    model.state.is_listed && differs_by(model, executor, |state| state.is_listed = false)
  }),
  ("OwnRefusalIsRetried", |model, executor| {
    differs_by(model, executor, |state| {
      state.offers = state.offers.wrapping_sub(1);
      state.gone += 1;
      (state.place, state.outcome, state.is_listed) = (Place::Outside, Outcome::Refused, false);
    })
  }),
];

fn rejects_each_mutant(mode: ReplayMode) {
  assert_all_rejected(MUTANTS.map(|(mutant, differs)| {
    let action = format!("mutant{mutant}");
    rejected_as_named(mutant, RefusalDriver::default(), Some(&action), differs, |driver| {
      replay(&format!("mutantStep{mutant}"), driver, mode)
    })
  }));
}

#[test]
fn execution_context_refusal_matches_the_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn execution_context_refusal_rejects_the_cached_mutants() {
  rejects_each_mutant(ReplayMode::Cache);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn execution_context_refusal_matches_quint_spec() {
  matches_the_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn execution_context_refusal_rejects_each_mutant() {
  rejects_each_mutant(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}
