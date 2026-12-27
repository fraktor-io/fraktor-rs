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
//! The boundary has no threads and the walk moves the clock, so the drive of the
//! system, or a step by hand, moves both wheels. Every compared value is read from the
//! two schedulers.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::io;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogPublisher};
use fraktor_actor_kernel::kernel::actor::scheduler::extension::ExtensionScheduler;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, Scheduler};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;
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
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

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

/// The fields of `State` in the model but the contract.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  extension: Extension,
  extension_open: bool,
  system_open: bool,
  extension_ran: bool,
  system_ran: bool,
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
  extension_ran: bool,
  system_ran: bool,
}

impl Bench {
  fn start(tick: SystemTick) -> Self {
    let clock = Arc::<HandClock>::default();
    let tick = match tick {
      | SystemTick::Finer => FINER_TICK,
      | SystemTick::Same => TICK,
      | SystemTick::Coarser => COARSER_TICK,
    };
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(Arc::<HandClock>::clone(&clock)))
      .with_setup(SchedulerSettings::new(tick));
    let system = ActorSystem::with_setup("ExtensionSchedulerMbt", Arc::<ThreadlessBoundary>::default(), setup);
    let log = LogPublisher::new(&system.event_stream(), "extension", LogClass::new(0));
    let extension = system
      .downgrade()
      .start_extension_scheduler(SchedulerSettings::new(TICK), "cluster-scheduler", log)
      .expect("no thread is started that the platform could refuse");
    Self { clock, system, extension, extension_ran: false, system_ran: false }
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
    drop(self.system.terminate());
    self.system.run_until_idle();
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

impl State<ExtensionDriver> for Compared<Observed> {
  fn from_driver(driver: &ExtensionDriver) -> QuintResult<Self> {
    let nothing = Seen {
      extension: Extension::Absent,
      extension_open: false,
      system_open: false,
      extension_ran: false,
      system_ran: false,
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
      | "start" => {
        let tick = step.nondet_pick("tick").ok_or_else(|| io::Error::other("the step picks no `tick`"))?;
        self.start(SystemTick::deserialize(tick.clone())?);
      },
      | "mutantStartDelegatesToACoarseScheduler" => self.start(SystemTick::Coarser),
      | "mutantStartDedicatesBesideAFineScheduler" => self.start(SystemTick::Same),
      | "passTime" => self.bench()?.pass_time(),
      | "close" | "mutantCloseEndsTheSystemScheduler" | "mutantCloseKeepsTheDedicatedScheduler" => {
        let bench = self.bench()?;
        bench.extension.close();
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
