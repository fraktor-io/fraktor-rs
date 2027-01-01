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

//! Replays `../kernel/specs/boundary/extension_scheduler_boundary.qnt` against the
//! scheduler that an extension of a real `ActorSystem` starts (#3274).
//!
//! Where the boundary has no threads, the walk moves the clock, and the drive of the
//! system, or a step by hand, moves both wheels. Where it has, a task can hold the thread of
//! the dedicated scheduler while the extension closes it (#4007). Every compared value is read
//! from the two schedulers, the log, and the answer of `close`.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::filter::LoggingFilter;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, LogClass, LogLevel, LogPublisher};
use fraktor_actor_kernel::kernel::actor::scheduler::extension::ExtensionScheduler;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, Scheduler};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_port::scheduler::{SchedulerCloseError, TickOutcome};
use fraktor_actor_port::Clock;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/boundary/extension_scheduler_boundary.qnt";
const SEED: &str = "0x3274";
const SAMPLES: usize = 30;
const STEPS: usize = 12;

/// The tick that the extension asks for, and the delay of the tasks.
const TICK: Duration = Duration::from_millis(20);
const FINER_TICK: Duration = Duration::from_millis(10);
const COARSER_TICK: Duration = Duration::from_millis(100);
/// Within this time a scheduler that ticks often enough runs its task, and one with the
/// coarser tick does not.
const SOON: Duration = Duration::from_millis(60);
/// Within this time a scheduler with the coarser tick has run its task, too.
const LATER: Duration = Duration::from_millis(400);
/// How long `close` waits for a held tick, which does not end before. So it can be short.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(10);
/// A thread that should act has done so within this time.
const LIMIT: Duration = Duration::from_secs(10);

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// A clock that the walk moves.
#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().expect("clock")
  }
}

/// A platform that has a queue and nothing else.
#[derive(Default)]
struct ThreadlessBoundary(ChannelBoundary);

impl ShardBoundary for ThreadlessBoundary {
  fn close(&self) {
    self.0.close();
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum SystemTick {
  Finer,
  Same,
  Coarser,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Extension {
  Absent,
  Delegates,
  Dedicated,
}

/// What the log of the extension's scheduler does with an error.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum ErrorFilter {
  Passes,
  Refuses,
}

impl LoggingFilter for ErrorFilter {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    *self == Self::Passes
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum CloseAnswer {
  NotAsked,
  Succeeded,
  TimedOut,
}

/// The fields of `State` in the model but the contract.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  extension: Extension,
  extension_open: bool,
  system_open: bool,
  extension_ran: bool,
  system_ran: bool,
  error_filter: ErrorFilter,
  tick_held: bool,
  close_answer: CloseAnswer,
}

#[derive(Clone, Debug, Deserialize)]
struct Observed {
  state: Seen,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let state = &self.state;
    vec![
      ("extension", format!("{:?}", state.extension)),
      ("extensionOpen", state.extension_open.to_string()),
      ("systemOpen", state.system_open.to_string()),
      ("extensionRan", state.extension_ran.to_string()),
      ("systemRan", state.system_ran.to_string()),
      ("errorFilter", format!("{:?}", state.error_filter)),
      ("tickHeld", state.tick_held.to_string()),
      ("closeAnswer", format!("{:?}", state.close_answer)),
    ]
  }
}

/// Books a task on `scheduler` that raises the flag, unless the scheduler has closed.
fn book(scheduler: &dyn Scheduler) -> Option<Arc<AtomicBool>> {
  let ran = Arc::new(AtomicBool::new(false));
  let raised = Arc::clone(&ran);
  let task = FnSchedulerTask::new(move || raised.store(true, Ordering::SeqCst));
  scheduler.schedule_once(TICK, Arc::new(task), Arc::new(InlineTaskExecutor::new())).ok().map(|_| ran)
}

fn has_run(booked: &Option<Arc<AtomicBool>>) -> bool {
  booked.as_ref().is_some_and(|ran| ran.load(Ordering::SeqCst))
}

/// Returns whether `scheduler` takes a task, and takes it back.
fn is_open(scheduler: &dyn Scheduler) -> bool {
  let executor = Arc::new(InlineTaskExecutor::new());
  match scheduler.schedule_once(LATER, Arc::new(FnSchedulerTask::new(|| {})), executor) {
    | Ok(booked) => booked.cancel(),
    | Err(_) => false,
  }
}

struct Bench {
  clock: Arc<HandClock>,
  system: ActorSystem,
  extension: ExtensionScheduler,
  log: LogPublisher,
  extension_ran: bool,
  system_ran: bool,
  /// Raised while the task holds the thread of the dedicated scheduler.
  tick_held: Arc<AtomicBool>,
  /// The task lets the thread go when this drops. Without it the boundary has no threads.
  hold: Option<Sender<()>>,
  close_answer: CloseAnswer,
}

impl Bench {
  /// A system without threads, on a clock that the walk moves.
  fn start(tick: SystemTick) -> Self {
    let clock = Arc::<HandClock>::default();
    let tick = match tick {
      | SystemTick::Finer => FINER_TICK,
      | SystemTick::Same => TICK,
      | SystemTick::Coarser => COARSER_TICK,
    };
    let setup =
      ActorSystemSetup::empty()
        .with_setup(SchedulerSettings::new(tick))
        .with_setup(ClockSetup::new(Arc::<HandClock>::clone(&clock)));
    let system = ActorSystem::with_setup("ExtensionSchedulerMbt", Arc::<ThreadlessBoundary>::default(), setup);
    Self::extend(clock, system, ErrorFilter::Passes)
  }

  /// A system with threads, where a task holds the one of the dedicated scheduler.
  fn start_with_held_tick(filter: ErrorFilter) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(COARSER_TICK));
    let system = ActorSystem::with_setup("ExtensionSchedulerMbt", Arc::new(ChannelBoundary::new()), setup);
    let mut bench = Self::extend(Arc::default(), system, filter);
    bench.hold_tick();
    bench
  }

  fn extend(clock: Arc<HandClock>, system: ActorSystem, filter: ErrorFilter) -> Self {
    let log = LogPublisher::with_filter(&system.event_stream(), "extension", LogClass::new(0), Arc::new(filter));
    let settings = SchedulerSettings::new(TICK).with_shutdown_timeout(SHUTDOWN_TIMEOUT);
    let extension = system
      .downgrade()
      .start_extension_scheduler(settings, "cluster-scheduler", log.clone())
      .expect("the platform starts the thread, if there is one");
    Self {
      clock,
      system,
      extension,
      log,
      extension_ran: false,
      system_ran: false,
      tick_held: Arc::default(),
      hold: None,
      close_answer: CloseAnswer::NotAsked,
    }
  }

  /// Lets a task hold the thread of the dedicated scheduler until the bench drops.
  fn hold_tick(&mut self) {
    let (started, in_tick) = channel();
    let (hold, released) = channel::<()>();
    let (started, released) = (Mutex::new(started), Mutex::new(released));
    let held = Arc::clone(&self.tick_held);
    let task = FnSchedulerTask::new(move || {
      held.store(true, Ordering::SeqCst);
      started.lock().expect("one thread runs the task").send(()).unwrap_or(());
      // Only the drop of the sender ends this wait.
      released.lock().expect("one thread runs the task").recv().unwrap_or(());
      held.store(false, Ordering::SeqCst);
    });
    self.hold = Some(hold);
    self.extension.schedule_once(TICK, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("it is open");
    in_tick.recv_timeout(dilated(LIMIT)).expect("the thread of the dedicated scheduler runs the task");
  }

  fn close(&mut self) {
    self.close_answer = match self.extension.close() {
      | Ok(()) => CloseAnswer::Succeeded,
      | Err(SchedulerCloseError::TimedOut { .. }) => CloseAnswer::TimedOut,
    };
  }

  fn advance_clock(&self, time: Duration) {
    *self.clock.0.lock().expect("clock") += time;
  }

  /// Moves the wheels as a tick driver does, step by step.
  fn step_for(&self, time: Duration) {
    self.advance_clock(time);
    while self.system.advance_scheduler_tick() == TickOutcome::Advanced {}
  }

  fn drive_for(&mut self, time: Duration) {
    self.advance_clock(time);
    self.system.run_until_idle();
  }

  fn pass_time(&mut self) {
    let of_extension = book(&self.extension);
    let of_system = book(&*self.system.scheduler());
    self.step_for(SOON);
    self.extension_ran = has_run(&of_extension);
    self.drive_for(LATER);
    self.system_ran = has_run(&of_system);
  }

  fn end_system(&mut self) {
    if self.hold.is_some() {
      drop(self.system.terminate_and_run());
    } else {
      drop(self.system.terminate());
      self.system.run_until_idle();
    }
  }

  fn forget_the_tasks(&mut self) {
    self.extension_ran = false;
    self.system_ran = false;
  }

  fn seen(&self) -> Seen {
    let extension = if self.extension.is_dedicated() { Extension::Dedicated } else { Extension::Delegates };
    Seen {
      extension,
      extension_open: is_open(&self.extension),
      system_open: is_open(&*self.system.scheduler()),
      extension_ran: self.extension_ran,
      system_ran: self.system_ran,
      error_filter: if self.log.is_enabled(LogLevel::Error) { ErrorFilter::Passes } else { ErrorFilter::Refuses },
      tick_held: self.tick_held.load(Ordering::SeqCst),
      close_answer: self.close_answer,
    }
  }
}

impl Drop for Bench {
  fn drop(&mut self) {
    self.end_system();
  }
}

struct ExtensionDriver {
  trail: Rc<RefCell<Trail>>,
  bench: Option<Bench>,
}

impl ExtensionDriver {
  fn bench(&mut self) -> QuintResult<&mut Bench> {
    Ok(self.bench.as_mut().ok_or_else(|| io::Error::other("the extension has no scheduler"))?)
  }

  fn start(&mut self, tick: SystemTick) {
    self.bench = Some(Bench::start(tick));
  }
}

/// What the walk chose for `name`.
fn pick<'a, T: Deserialize<'a>>(step: &'a dyn StepView, name: &str) -> QuintResult<T> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(value.clone())?)
}

impl State<ExtensionDriver> for Compared<Observed> {
  fn from_driver(driver: &ExtensionDriver) -> QuintResult<Self> {
    let nothing = Seen {
      extension: Extension::Absent,
      extension_open: false,
      system_open: false,
      extension_ran: false,
      system_ran: false,
      error_filter: ErrorFilter::Passes,
      tick_held: false,
      close_answer: CloseAnswer::NotAsked,
    };
    let state = driver.bench.as_ref().map_or(nothing, Bench::seen);
    Ok(Self::observed(Observed { state }, &driver.trail))
  }
}

impl ReplayDriver for ExtensionDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" | "release" => self.bench = None,
      | "start" => self.start(pick(step, "tick")?),
      | "startWithHeldTick" => self.bench = Some(Bench::start_with_held_tick(pick(step, "ofErrors")?)),
      | "mutantStartDelegatesToACoarseScheduler" => self.start(SystemTick::Coarser),
      | "mutantStartDedicatesBesideAFineScheduler" => self.start(SystemTick::Same),
      | "passTime" => self.bench()?.pass_time(),
      | "close"
      | "mutantCloseEndsTheSystemScheduler"
      | "mutantCloseKeepsTheDedicatedScheduler"
      | "mutantRefusedTimeoutIsLost"
      | "mutantTimeoutIsReportedAgain" => {
        let bench = self.bench()?;
        bench.close();
        bench.forget_the_tasks();
      },
      | "endSystem" => {
        let bench = self.bench()?;
        bench.end_system();
        bench.forget_the_tasks();
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ExtensionDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("extension_scheduler_boundary".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = ExtensionDriver { trail: Rc::clone(&trail), bench: None };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert!(steps > SAMPLES, "the walks take steps");
  assert_eq!(differences, Differences::new(), "the schedulers follow the model");
}

/// Each broken model parts from the schedulers at its own action, in the fields it changes.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let mutants = [
    (
      "mutantStepStartDelegatesToACoarseScheduler",
      "mutantStartDelegatesToACoarseScheduler",
      &[("extension", "Delegates", "Dedicated")][..],
    ),
    (
      "mutantStepStartDedicatesBesideAFineScheduler",
      "mutantStartDedicatesBesideAFineScheduler",
      &[("extension", "Dedicated", "Delegates")][..],
    ),
    (
      "mutantStepCloseEndsTheSystemScheduler",
      "mutantCloseEndsTheSystemScheduler",
      &[("extensionOpen", "false", "true"), ("systemOpen", "false", "true")][..],
    ),
    (
      "mutantStepCloseKeepsTheDedicatedScheduler",
      "mutantCloseKeepsTheDedicatedScheduler",
      &[("extensionOpen", "true", "false")][..],
    ),
    ("mutantStepRefusedTimeoutIsLost", "mutantRefusedTimeoutIsLost", &[("closeAnswer", "Succeeded", "TimedOut")][..]),
    (
      "mutantStepTimeoutIsReportedAgain",
      "mutantTimeoutIsReportedAgain",
      &[("closeAnswer", "TimedOut", "Succeeded")][..],
    ),
  ];
  for (step, action, found) in mutants {
    let (_, differences) = replay(step, mode);
    assert_eq!(differences, differences_after(action, found), "{step} differs after `{action}`");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn extension_scheduler_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn extension_scheduler_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn extension_scheduler_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn extension_scheduler_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
