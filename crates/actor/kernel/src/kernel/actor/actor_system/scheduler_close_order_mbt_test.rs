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

//! Replays traces of `crates/actor/kernel/specs/interface/scheduler_close_order_contract.qnt` on
//! a real system (#2554).
//!
//! The default dispatcher of the system has threads that end it, or the
//! caller of `run_until_idle` does, on a thread the replay starts. A callback
//! runs on that thread and stops there: it does what the replay asks of it
//! until the replay lets it return or panic. So a step of the model that
//! happens in a callback is a call the real callback makes.
//!
//! The clock moves only in `elapse`, and the thread that lets the time pass
//! also fires the wheel. That the scheduler's own thread fires while a
//! callback runs is checked by
//! `crates/actor/bundle/tests/scheduler_in_termination_callback_test.rs`.
//!
//! Every task tells what became of it when it is dropped, and whether the
//! scheduler is open is read from the wheel. Only how many callbacks and
//! tasks the replay asked for is the driver's bookkeeping.

use alloc::{boxed::Box, format, string::String, vec};
use core::result::Result as CoreResult;
use core::time::Duration;

use std::io;
use std::sync::{mpsc, Mutex};
use std::thread;
use std::time::Instant;

use fraktor_actor_port::{
  Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
  WakeSignalFactory,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use portable_atomic::{AtomicBool, AtomicU64, Ordering};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::Deserialize;

use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_rejects_mutants_at, dilated, pick_bool, run_mbt, ChannelBoundary, CondvarSignal, TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/interface/scheduler_close_order_contract.qnt";
const SEED: &str = "0x2554";
const SAMPLES: usize = 300;
const STEPS: usize = 14;
/// How long the replay waits for the threads of the system.
const LIMIT: Duration = Duration::from_secs(10);
/// The delay of every task, which `elapse` lets pass.
const DELAY: Duration = Duration::from_secs(1);

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CloseOrderState {
  threads: bool,
  registered: i64,
  started: i64,
  latest: i64,
  running: bool,
  open: bool,
  accepted: i64,
  refused: i64,
  fired: i64,
  ran_on_close: i64,
  dropped: i64,
  completed: bool,
  completed_at_close: bool,
  last_action: String,
}

/// Runs each task on a thread of its own, and refuses every task once it is
/// shut down.
#[derive(Default)]
struct ThreadPerTask(AtomicBool);

impl DispatcherExecutor for ThreadPerTask {
  fn execute(&self, task: Runnable) -> CoreResult<(), ExecutionFailure> {
    if self.0.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task).into());
    }
    thread::spawn(move || task.run());
    Ok(())
  }

  fn shutdown(&self) {
    self.0.store(true, Ordering::SeqCst);
  }
}

struct ThreadPerTaskFactory;

impl DispatcherExecutorFactory for ThreadPerTaskFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPerTask::default())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct Signals;

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

#[derive(Default)]
struct HandClock(AtomicU64);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// What became of the tasks.
#[derive(Debug, Default)]
struct Outcomes {
  fired: i64,
  ran_on_close: i64,
  dropped: i64,
  completed_at_close: bool,
}

/// A task that adds to the outcomes when it runs, or when it is dropped
/// without having run.
struct Fate {
  outcomes: Arc<Mutex<Outcomes>>,
  scheduler: Arc<LightArrayRevolverScheduler>,
  end: TerminationFuture,
  ran: AtomicBool,
}

impl Fate {
  fn run(&self) {
    self.ran.store(true, Ordering::SeqCst);
    let closed = self.scheduler.is_closed();
    let completed = self.end.is_completed();
    let mut outcomes = self.outcomes.lock().unwrap();
    if closed {
      outcomes.ran_on_close += 1;
      outcomes.completed_at_close |= completed;
    } else {
      outcomes.fired += 1;
    }
  }
}

impl Drop for Fate {
  fn drop(&mut self) {
    if !self.ran.load(Ordering::SeqCst) {
      self.outcomes.lock().unwrap().dropped += 1;
    }
  }
}

/// What a callback, or the replay itself, does to the system.
struct Hands {
  system: WeakActorSystem,
  scheduler: Arc<LightArrayRevolverScheduler>,
  context: Arc<dyn TaskExecutor>,
  clock: Arc<HandClock>,
  end: TerminationFuture,
  outcomes: Arc<Mutex<Outcomes>>,
}

impl Hands {
  fn book(&self, on_close: bool) -> CoreResult<(), ScheduleError> {
    // The scheduler drops its tasks when it closes, so a task that holds the
    // scheduler does not keep it.
    let fate = Fate {
      outcomes: Arc::clone(&self.outcomes),
      scheduler: Arc::clone(&self.scheduler),
      end: self.end.clone(),
      ran: AtomicBool::new(false),
    };
    let run = move || fate.run();
    let task = if on_close { FnSchedulerTask::run_on_close(run) } else { FnSchedulerTask::new(run) };
    let task: Arc<dyn SchedulerTask> = Arc::new(task);
    self.scheduler.schedule_once(DELAY, task, Arc::clone(&self.context)).map(|_| ())
  }

  /// Lets the time of every waiting task come. The wheel takes a task in at
  /// the next tick, so it ticks once before the clock moves.
  fn elapse(&self) {
    self.system.run_until_idle();
    let passed = u64::try_from((DELAY * 2).as_nanos()).expect("a small delay");
    self.clock.0.fetch_add(passed, Ordering::SeqCst);
    self.system.run_until_idle();
  }
}

/// What the replay asks of the callback that runs.
enum Command {
  Book(bool),
  Elapse,
  Return,
  Panic,
}

type Booked = CoreResult<(), ScheduleError>;

struct Rig {
  // Dropped before the system: dropping the system runs the callbacks that
  // are left, and each of them returns once nobody can send it a command.
  commands: mpsc::Sender<Command>,
  system: Option<ActorSystem>,
  hands: Arc<Hands>,
  listening: Arc<Mutex<mpsc::Receiver<Command>>>,
  done: (mpsc::Sender<Booked>, mpsc::Receiver<Booked>),
  started: (mpsc::Sender<i64>, mpsc::Receiver<i64>),
  state: CloseOrderState,
}

impl Rig {
  fn new(threads: bool) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let clock = Arc::new(HandClock::default());
    let system = if threads {
      let dispatchers = Dispatchers::with_defaults().with_executor(
        DEFAULT_DISPATCHER_ID,
        Arc::new(ThreadPerTaskFactory),
        Throughput::new(5),
      );
      let setup = ActorSystemSetup::empty()
        .with_setup(DispatcherPrerequisites::new(Arc::new(Signals)))
        .with_setup(dispatchers)
        .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
        .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
      ActorSystem::with_setup("SchedulerCloseOrder", boundary, setup)
    } else {
      ActorSystem::with_setup(
        "SchedulerCloseOrder",
        boundary,
        ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>)),
      )
    };
    let (commands, listening) = mpsc::channel();
    let hands = Hands {
      system: system.downgrade(),
      scheduler: Arc::clone(system.scheduler.wheel().expect("the system has a wheel")),
      context: system.execution_context(),
      clock,
      end: system.when_terminated(),
      outcomes: Arc::default(),
    };
    Self {
      commands,
      system: Some(system),
      hands: Arc::new(hands),
      listening: Arc::new(Mutex::new(listening)),
      done: mpsc::channel(),
      started: mpsc::channel(),
      state: CloseOrderState { threads, last_action: String::from("init"), ..CloseOrderState::default() },
    }
  }

  fn register(&mut self) -> Result {
    self.state.registered += 1;
    let number = self.state.registered;
    let (started, done) = (self.started.0.clone(), self.done.0.clone());
    let (hands, listening) = (Arc::clone(&self.hands), Arc::clone(&self.listening));
    let system = self.system.as_ref().ok_or_else(|| io::Error::other("the end has started"))?;
    system.register_on_termination(move || {
      started.send(number).unwrap_or(());
      loop {
        let command = listening.lock().unwrap().recv();
        match command {
          | Ok(Command::Book(on_close)) => done.send(hands.book(on_close)).unwrap_or(()),
          | Ok(Command::Elapse) => {
            hands.elapse();
            done.send(Ok(())).unwrap_or(());
          },
          | Ok(Command::Return) | Err(_) => return,
          | Ok(Command::Panic) => panic!("the callback fails"),
        }
      }
    })?;
    Ok(())
  }

  /// Does `command` where the model is: in the callback that runs, or on the
  /// replay's thread.
  fn ask(&self, command: Command) -> Result<Booked> {
    if !self.state.running {
      return Ok(match command {
        | Command::Book(on_close) => self.hands.book(on_close),
        | _ => {
          self.hands.elapse();
          Ok(())
        },
      });
    }
    self.commands.send(command)?;
    Ok(self.done.1.recv_timeout(dilated(LIMIT))?)
  }

  fn book(&mut self, on_close: bool) -> Result {
    match self.ask(Command::Book(on_close))? {
      | Ok(()) => self.state.accepted += 1,
      | Err(ScheduleError::SchedulerShutDown(message)) if message == "cannot enqueue after timer shutdown" => {
        self.state.refused += 1;
      },
      | Err(error) => return Err(io::Error::other(format!("the task was refused with {error:?}")).into()),
    }
    Ok(())
  }

  fn terminate(&mut self) -> Result {
    let mut system = self.system.take().ok_or_else(|| io::Error::other("the end has started"))?;
    if self.state.threads {
      drop(system.terminate());
      self.system = Some(system);
    } else {
      thread::spawn(move || {
        drop(system.terminate());
        system.run_until_idle();
      });
    }
    self.await_the_end_going_on()
  }

  fn leave_callback(&mut self, command: Command) -> Result {
    self.commands.send(command)?;
    self.state.running = false;
    self.await_the_end_going_on()
  }

  /// Waits until the next callback has started or the end has completed.
  fn await_the_end_going_on(&mut self) -> Result {
    let deadline = Instant::now() + dilated(LIMIT);
    while Instant::now() < deadline {
      if let Ok(number) = self.started.1.recv_timeout(dilated(Duration::from_millis(1))) {
        self.state.started += 1;
        self.state.latest = number;
        self.state.running = true;
        return Ok(());
      }
      if self.hands.end.is_completed() {
        return Ok(());
      }
    }
    Err(io::Error::other("the end of the system stopped").into())
  }

  /// Tasks that fire run on the threads of the dispatcher, so the outcomes
  /// are read once they account for every task that fired.
  fn await_fired(&self, waited: i64) -> Result {
    let deadline = Instant::now() + dilated(LIMIT);
    while self.hands.outcomes.lock().unwrap().fired < waited {
      if Instant::now() >= deadline {
        return Err(io::Error::other("a task whose time has come does not run").into());
      }
      thread::yield_now();
    }
    Ok(())
  }

  fn elapse(&mut self) -> Result {
    self.ask(Command::Elapse)?.map_err(|error| io::Error::other(format!("{error:?}")))?;
    self.await_fired(self.state.accepted)
  }
}

#[derive(Default)]
struct CloseOrderDriver(Option<Rig>);

impl ReplayDriver for CloseOrderDriver {
  type State = CloseOrderState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], ..Config::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if matches!(action, "init" | "initWith") {
      self.0 = Some(Rig::new(pick_bool(step, "threads")?));
      return Ok(());
    }
    let rig = self.0.as_mut().ok_or_else(|| io::Error::other("the trace has not started"))?;
    match action {
      | "register" => rig.register()?,
      | "book" => rig.book(pick_bool(step, "onClose")?)?,
      | "elapse" => rig.elapse()?,
      | "terminate" => rig.terminate()?,
      | "callbackReturns" => rig.leave_callback(Command::Return)?,
      | "callbackPanics" => rig.leave_callback(Command::Panic)?,
      | "stutter" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    rig.state.last_action = String::from(action);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for CloseOrderDriver {
  type State = CloseOrderState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<CloseOrderDriver> for CloseOrderState {
  fn from_driver(driver: &CloseOrderDriver) -> Result<Self> {
    let rig = driver.0.as_ref().ok_or_else(|| io::Error::other("the trace has not started"))?;
    let outcomes = rig.hands.outcomes.lock().unwrap();
    Ok(Self {
      threads: rig.state.threads,
      registered: rig.state.registered,
      started: rig.state.started,
      latest: rig.state.latest,
      running: rig.state.running,
      open: !rig.hands.scheduler.is_closed(),
      accepted: rig.state.accepted,
      refused: rig.state.refused,
      fired: outcomes.fired,
      ran_on_close: outcomes.ran_on_close,
      dropped: outcomes.dropped,
      completed: rig.hands.end.is_completed(),
      completed_at_close: outcomes.completed_at_close,
      last_action: rig.state.last_action.clone(),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_scheduler_closes_where_the_model_closes_it() {
  run_mbt(
    stringify!(the_scheduler_closes_where_the_model_closes_it),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    CloseOrderDriver::default(),
  );
}

type Mutant = TraceMutant<'static, CloseOrderState>;

// Each mutant breaks one rule of the model. The real system rejects it at the
// step the rule decides and on the field it decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_scheduler_rejects_each_broken_close_order() {
  const COMPLETE: &str = "startNext(st) else complete(closeScheduler(st, w))";
  assert_rejects_mutants_at(
    stringify!(the_scheduler_closes_where_the_model_closes_it),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // Before #2554: the scheduler closes before the callbacks run.
      (
        Mutant {
          name: "closes-before-the-callbacks",
          from: "{ ...st, running: true, open: st.open, started:",
          to: "{ ...st, running: true, open: false, started:",
          differs: |model, rust| model.running && !model.open && rust.running && rust.open,
        },
        "terminate",
      ),
      // The last callback panics, and the end completes with an open scheduler.
      (
        Mutant {
          name: "a-panic-skips-the-close",
          from: COMPLETE,
          to: "startNext(st) else if (st.lastAction == \"callbackPanics\") complete(st) else complete(closeScheduler(st, w))",
          differs: |model, rust| model.completed && model.open && rust.completed && !rust.open,
        },
        "callbackPanics",
      ),
      // The end completes first, and the scheduler closes after it.
      (
        Mutant {
          name: "completes-before-the-close",
          from: COMPLETE,
          to: "startNext(st) else if (st.lastAction == \"callbackReturns\") closeScheduler(complete(st), w) else complete(closeScheduler(st, w))",
          differs: |model, rust| model.completed_at_close && !rust.completed_at_close,
        },
        "callbackReturns",
      ),
    ],
    CloseOrderDriver::default,
  );
}

// What closing does to the tasks that wait.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_scheduler_rejects_each_broken_close() {
  assert_rejects_mutants_at(
    stringify!(the_scheduler_closes_where_the_model_closes_it),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      (
        Mutant {
          name: "close-drops-the-closing-tasks",
          from: "    ranOnClose: st.ranOnClose + w.onClose,\n    dropped: st.dropped + w.plain,",
          to: "    ranOnClose: if (st.lastAction == \"callbackReturns\") 0 else w.onClose,\n    dropped: if (st.lastAction == \"callbackReturns\") w.plain + w.onClose else w.plain,",
          differs: |model, rust| model.dropped > rust.dropped && rust.ran_on_close > model.ran_on_close,
        },
        "callbackReturns",
      ),
      (
        Mutant {
          name: "a-closed-scheduler-accepts",
          from: "    if (s.open) all {",
          to: "    if (s.open or s.completed) all {",
          differs: |model, rust| model.accepted > rust.accepted && rust.refused > model.refused,
        },
        "book",
      ),
    ],
    CloseOrderDriver::default,
  );
}

#[test]
fn terminate_does_not_run_callbacks_inline_on_caller_thread() {
  for _ in 0..10 {
    let mut rig = Rig::new(true);
    rig.register().expect("register callback");
    // `terminate()` must return without running the blocking callback inline on
    // the caller thread; otherwise this would deadlock waiting for `Command::Return`.
    rig.terminate().expect("terminate hands callback to pool");
    assert!(rig.state.running, "callback must be running on a pool thread");
    rig.leave_callback(Command::Return).expect("callback completes and system terminates");
    assert!(rig.hands.end.is_completed(), "system termination must complete");
  }
}
