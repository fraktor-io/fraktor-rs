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

//! Replays the walks of `specs/boundary/logger_startup_wait_boundary.qnt` on real
//! starts of actor systems via `quint-connect` (#2871).
//!
//! Each walk starts a system on a thread of its own. Its logger runs on a pool,
//! and the default dispatcher has no thread, so a helper of the logger runs only
//! when the starting thread runs it. The execution host stops the starting
//! thread at each sleep of its wait for the logger and gives it a clock that
//! stands still, and the logger waits for its order as well. The driver lets one
//! of them go on at a time, so both take the steps in the order of the walk.

use alloc::{boxed::Box, format, rc::Rc, string::ToString, vec};
use core::{result, time::Duration};
use std::{
  io,
  sync::{Condvar, Mutex, MutexGuard},
  thread,
};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem},
    logging::{InitializeLogger, LoggerInitialized, LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
  sync::Arc,
  tests::{
    assert_all_rejected, dilated, rejected_as_named, resolve_seed, with_wait_hook, ChannelBoundary, CondvarSignal,
    WaitHook,
  },
};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/logger_startup_wait_boundary.qnt";
const SEED: &str = "0x2871";
const SAMPLES: usize = 100;
const STEPS: usize = 9;

/// One step of the model's clock, and its limit. Only the walk moves the clock.
const UNIT: Duration = Duration::from_secs(60);
const LIMIT: u32 = 3;
/// How long a thread may take to its next stop.
const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Wait {
  Asleep,
  Started,
  TimedOut,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Pending,
  Queued,
  Given,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Seen {
  state: Start,
}

/// The model's record without its contract.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Start {
  wait: Wait,
  answer: Answer,
  elapsed: u32,
}

/// Where the starting thread is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Starter {
  Runs,
  /// It sleeps in the wait for the logger until the driver wakes it.
  Sleeps,
  Ended(Wait),
}

/// What the logger does with `InitializeLogger`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Order {
  AskHelper,
  Answer,
  /// The walk is over without an answer.
  GiveUp,
}

/// Where the two threads and the driver meet.
struct Stage {
  /// The wait for the logger is on: it has the question, and nobody has
  /// answered yet.
  is_waiting: bool,
  starter: Starter,
  answer: Answer,
  order: Option<Order>,
  elapsed: u32,
  /// The readings of the clock when the wait began and when it ended.
  began: Option<Duration>,
  ended: Option<Duration>,
}

struct Meeting {
  stage: Mutex<Stage>,
  changed: Condvar,
}

impl Meeting {
  fn new() -> Self {
    let stage = Stage {
      is_waiting: false,
      starter: Starter::Runs,
      answer: Answer::Pending,
      order: None,
      elapsed: 0,
      began: None,
      ended: None,
    };
    Self { stage: Mutex::new(stage), changed: Condvar::new() }
  }

  fn stage(&self) -> MutexGuard<'_, Stage> {
    self.stage.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn change(&self, change: impl FnOnce(&mut Stage)) {
    change(&mut self.stage());
    self.changed.notify_all();
  }

  /// Waits until `holds`, or for as long as a thread may take.
  fn wait_until(&self, what: &str, holds: impl Fn(&Stage) -> bool) -> Result<MutexGuard<'_, Stage>> {
    let (stage, timeout) = self
      .changed
      .wait_timeout_while(self.stage(), dilated(PATIENCE), |stage| !holds(stage))
      .unwrap_or_else(|poisoned| poisoned.into_inner());
    if timeout.timed_out() {
      return Err(io::Error::other(format!("in vain: {what}")).into());
    }
    Ok(stage)
  }

  /// The logger or its helper answers.
  fn give_answer(&self) {
    self.change(|stage| {
      if stage.is_waiting {
        stage.answer = Answer::Given;
        stage.is_waiting = false;
      }
    });
  }
}

/// The waits of the starting thread. Only the ones for the logger are staged.
struct StartingWaits(Arc<Meeting>);

impl WaitHook for StartingWaits {
  /// The clock stands still while the thread waits for the logger, and runs on
  /// from there after it.
  fn wait_time(&self, now: Duration) -> Duration {
    let mut stage = self.0.stage();
    let began = *stage.began.get_or_insert(now);
    let staged = began + UNIT * stage.elapsed;
    if stage.elapsed >= LIMIT || matches!(stage.answer, Answer::Given) {
      let ended = *stage.ended.get_or_insert(now);
      return staged + now.saturating_sub(ended);
    }
    staged
  }

  fn before_sleep(&self, max: Duration) -> Duration {
    let mut stage = self.0.stage();
    if !stage.is_waiting {
      return max;
    }
    stage.starter = Starter::Sleeps;
    self.0.changed.notify_all();
    drop(self.0.changed.wait_while(stage, |stage| stage.starter == Starter::Sleeps));
    Duration::ZERO
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

struct ThreadPerTask;

impl DispatcherExecutor for ThreadPerTask {
  fn execute(&self, runnable: Runnable) -> result::Result<(), ExecutionFailure> {
    thread::spawn(move || runnable.run());
    Ok(())
  }

  fn shutdown(&self) {}
}

struct ThreadPerTaskFactory;

impl DispatcherExecutorFactory for ThreadPerTaskFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPerTask)
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPerTask)
  }
}

/// The helper of the logger, which only the starting thread can run.
struct Helper(Arc<Meeting>);

impl Actor for Helper {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(reply_to) = message.downcast_ref::<ActorRef>() {
      self.0.give_answer();
      context.tell(reply_to, LoggerInitialized);
    }
    Ok(())
  }
}

/// The logger on the pool. It does what the walk says once it has the question.
struct OrderedLogger(Arc<Meeting>);

impl Actor for OrderedLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if !message.is::<InitializeLogger>() {
      return Ok(());
    }
    self.0.change(|stage| stage.is_waiting = true);
    let order = self.0.wait_until("the order for the logger", |stage| stage.order.is_some()).ok();
    let order = order.and_then(|stage| stage.order);
    let asker = context.sender();
    match order {
      | Some(Order::AskHelper) => {
        let meeting = Arc::clone(&self.0);
        let props = Props::new(move || Helper(Arc::clone(&meeting))).with_dispatcher(DEFAULT_DISPATCHER_ID);
        let helper = context.actor_of(props, "helper").expect("the helper starts");
        context.tell(&helper, asker);
        self.0.change(|stage| stage.answer = Answer::Queued);
      },
      | Some(Order::Answer) => {
        context.tell(&asker, LoggerInitialized);
        self.0.give_answer();
      },
      | Some(Order::GiveUp) | None => {},
    }
    Ok(())
  }
}

fn start_system(meeting: &Arc<Meeting>) -> Wait {
  let logger = Props::new({
    let meeting = Arc::clone(meeting);
    move || OrderedLogger(Arc::clone(&meeting))
  });
  let pool: Arc<dyn DispatcherExecutorFactory> = Arc::from(Box::new(ThreadPerTaskFactory) as Box<_>);
  let setup = ActorSystemSetup::empty()
    .and(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .and(Dispatchers::with_defaults().with_executor("logger-pool", pool, Throughput::new(1)))
    .and(LoggingSettings::defaults().with_logger_startup_timeout(UNIT * LIMIT))
    .and(
      LoggersSetup::defaults()
        .with_loggers_dispatcher("logger-pool")
        .with_loggers(vec![LoggerSpec::new("Ordered", logger)]),
    );
  match ActorSystem::try_with_setup("LoggerStartupWait", Arc::new(ChannelBoundary::new()), setup) {
    | Ok(system) => {
      drop(system.terminate());
      Wait::Started
    },
    | Err(error) => {
      let text = error.to_string();
      assert!(text.contains("[TIMEOUT]"), "the start fails for another reason: {text}");
      Wait::TimedOut
    },
  }
}

/// The start of one walk.
struct StartDriver {
  meeting: Arc<Meeting>,
}

impl StartDriver {
  fn new() -> Self {
    Self { meeting: Arc::new(Meeting::new()) }
  }

  /// Starts a system, up to the first sleep of the wait for the logger.
  fn start(&mut self) -> Result {
    self.let_go();
    self.meeting = Arc::new(Meeting::new());
    let meeting = Arc::clone(&self.meeting);
    // The thread is not joined: `let_go` lets it come to its end.
    thread::spawn(move || {
      let hook = Rc::new(StartingWaits(Arc::clone(&meeting)));
      let wait = with_wait_hook(hook, || start_system(&meeting));
      meeting.change(|stage| stage.starter = Starter::Ended(wait));
    });
    self.wait_for_the_starter()
  }

  /// Waits until the starting thread sleeps or has come to its end.
  fn wait_for_the_starter(&self) -> Result {
    self.meeting.wait_until("the next stop of the starting thread", |stage| stage.starter != Starter::Runs).map(drop)
  }

  /// Gives the logger its order, and waits until it has done it.
  fn order(&self, order: Order) -> Result {
    self.meeting.change(|stage| stage.order = Some(order));
    self.meeting.wait_until("the logger", |stage| stage.answer != Answer::Pending).map(drop)
  }

  /// Wakes the starting thread, up to its next sleep or its end.
  fn look(&self) -> Result {
    self.meeting.change(|stage| {
      if stage.starter == Starter::Sleeps {
        stage.starter = Starter::Runs;
        if stage.elapsed >= LIMIT {
          // The end of the start waits for the logger to stop.
          stage.is_waiting = false;
          stage.order.get_or_insert(Order::GiveUp);
        }
      }
    });
    self.wait_for_the_starter()
  }

  /// Lets both threads come to their end.
  fn let_go(&self) {
    self.meeting.change(|stage| {
      stage.is_waiting = false;
      stage.elapsed = LIMIT;
      stage.order.get_or_insert(Order::GiveUp);
      if stage.starter == Starter::Sleeps {
        stage.starter = Starter::Runs;
      }
    });
  }
}

impl Drop for StartDriver {
  fn drop(&mut self) {
    self.let_go();
  }
}

impl State<StartDriver> for Seen {
  fn from_driver(driver: &StartDriver) -> Result<Self> {
    let stage = driver.meeting.stage();
    let wait = match stage.starter {
      | Starter::Sleeps => Wait::Asleep,
      | Starter::Ended(wait) => wait,
      | Starter::Runs => return Err(io::Error::other("the starting thread runs").into()),
    };
    Ok(Self { state: Start { wait, answer: stage.answer, elapsed: stage.elapsed } })
  }
}

impl ReplayDriver for StartDriver {
  type State = Seen;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.start(),
      | "askHelper" => self.order(Order::AskHelper),
      | "answer" => self.order(Order::Answer),
      | "passTime" => {
        self.meeting.change(|stage| stage.elapsed += 1);
        Ok(())
      },
      // A mutant names another end of the same look.
      | "look" | "mutantLookStopsAtIdle" | "mutantLookOnlySleeps" | "mutantLookStartsWithoutAnAnswer" => self.look(),
      | "rest" => Ok(()),
      | action => Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for StartDriver {
  type State = Seen;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay<D>(mode: ReplayMode, step: &str, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = Config {
    test_name: step.into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: None,
      init: None,
      step: Some(step.into()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: resolve_seed(SEED),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

fn matches_the_model(mode: ReplayMode) {
  replay(mode, "step", StartDriver::new()).unwrap_or_else(|error| panic!("{error:#}"));
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

/// The mutant's outcome of a look and the system's, each as the wait and the
/// answer.
type Outcomes = ((Wait, Answer), (Wait, Answer));

fn part_as(model: &Seen, real: &Seen, outcomes: Outcomes) -> bool {
  let outcome = |seen: &Seen| (seen.state.wait, seen.state.answer);
  (outcome(model), outcome(real)) == outcomes
}

/// Whether the model's end of a walk, the first argument, and the system's
/// part in the way that a mutant names.
type Differs = fn(&Seen, &Seen) -> bool;

// Negative controls: each mutant ends or goes on with the wait in one wrong way,
// and the real start leaves its walks at that very look. `mutantLookOnlySleeps`
// is the behavior before #2847, which stopped at the first idle moment.
fn rejects_each_mutant(mode: ReplayMode) {
  let mutants: [(&str, &str, Differs); 3] = [
    ("mutantStepLookStopsAtIdle", "mutantLookStopsAtIdle", |model, real| {
      part_as(model, real, ((Wait::TimedOut, Answer::Pending), (Wait::Asleep, Answer::Pending)))
    }),
    ("mutantStepLookOnlySleeps", "mutantLookOnlySleeps", |model, real| {
      part_as(model, real, ((Wait::Asleep, Answer::Queued), (Wait::Started, Answer::Given)))
    }),
    ("mutantStepLookStartsWithoutAnAnswer", "mutantLookStartsWithoutAnAnswer", |model, real| {
      model.state.wait == Wait::Started && real.state.wait == Wait::TimedOut && model.state.answer == real.state.answer
    }),
  ];
  assert_all_rejected(mutants.into_iter().map(|(walks, action, differs)| {
    rejected_as_named(walks, StartDriver::new(), Some(action), differs, |driver| replay(mode, walks, driver))
  }));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logger_startup_wait_mbt() {
  matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn logger_startup_wait_mbt_rejects_each_mutant() {
  rejects_each_mutant(mode_of_the_run());
}

#[test]
fn logger_startup_wait_matches_cached_walks() {
  matches_the_model(ReplayMode::Cache);
}

#[test]
fn logger_startup_wait_rejects_each_cached_mutant() {
  rejects_each_mutant(ReplayMode::Cache);
}
