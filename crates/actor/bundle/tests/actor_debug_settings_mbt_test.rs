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

//! Replays `../kernel/specs/interface/actor_debug_settings_contract.qnt` on real actor systems, whose
//! event stream has a listener that counts the events of each step.
//!
//! Each walk is replayed twice: on a system that the test drives by hand, and on one that
//! `StdRuntimeSetup` starts on threads of its own. Nobody drives the latter. A step on it ends when the
//! actors themselves have noted their work, so a wake-up that the dispatcher forgets stops the replay.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::mem;
use std::rc::Rc;
use std::result::Result as StdResult;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::{ChannelBoundary, StdRuntimeSetup};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::{DebugSettings, LoggingSettings};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deploy, DeployedRouter, Deployer};
use fraktor_actor_kernel::kernel::actor::logging::{
  Debug as DebugEvent, InitializeLogger, LogEvent, LogLevel, LoggerInitialized, LoggerSpec, LoggersSetup, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/actor_debug_settings_contract.qnt";
const MODULE: &str = "actor_debug_settings_contract";
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (80, 6);
/// `ROUTEES` of the model.
const ROUTEES: usize = 2;

/// Whose threads run the systems of a replay.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Home {
  /// The thread of the test, which drives the system by hand.
  #[default]
  Test,
  /// The threads that the system starts for itself.
  System,
}

impl Home {
  const ALL: [Self; 2] = [Self::Test, Self::System];

  fn start(self, setup: ActorSystemSetup) -> ActorSystem {
    const NAME: &str = "ActorDebugSettingsMbt";
    match self {
      | Self::Test => ActorSystem::with_setup(NAME, Arc::new(ChannelBoundary::new()), setup),
      | Self::System => ActorSystem::create_with_setup(NAME, setup.with_setup(StdRuntimeSetup)).expect("a system"),
    }
  }
}

/// What the actors of a walk have done: the starts, and the messages that they left unhandled.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Work {
  started: usize,
  left: usize,
}

#[derive(Default)]
struct Notes {
  done: Mutex<Work>,
  changed: Condvar,
}

impl Notes {
  fn note(&self, change: impl FnOnce(&mut Work)) {
    change(&mut self.done.lock().unwrap());
    self.changed.notify_all();
  }

  /// Waits until the actors have done as much as `given`. The provider warns before an actor starts, and
  /// an event reaches the listener on the thread that publishes it, so no event of the step comes later.
  fn await_work(&self, given: Work) {
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(20));
    let done = self.done.lock().unwrap();
    let (done, _) = self
      .changed
      .wait_timeout_while(done, limit, |done| done.started < given.started || done.left < given.left)
      .unwrap();
    assert_eq!(*done, given, "the system does its work, and no more, without a caller");
  }
}

struct QuietLogger;

impl Actor for QuietLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
    }
    Ok(())
  }
}

struct HandlesNothing(Arc<Notes>);

impl HandlesNothing {
  fn props(notes: &Arc<Notes>) -> Props {
    let notes = Arc::clone(notes);
    Props::new(move || Self(Arc::clone(&notes)))
  }
}

impl Actor for HandlesNothing {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> StdResult<(), ActorError> {
    self.0.note(|done| done.started += 1);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    context.unhandled(message);
    self.0.note(|done| done.left += 1);
    Ok(())
  }
}

/// What the listener got since the last step, as the model's `Seen` names it.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
struct Seen {
  forwarded: i64,
  warned: i64,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![("forwarded", self.forwarded.to_string()), ("warned", self.warned.to_string())]
  }
}

struct Scene {
  home: Home,
  system: ActorSystem,
  notes: Arc<Notes>,
  /// What the steps so far have given the actors to do.
  given: Work,
  level: LogLevel,
  listened: Arc<Mutex<Seen>>,
  _listener: ActorRef,
  made: usize,
}

impl Scene {
  fn new(home: Home, unhandled: bool, misconfiguration: bool, logs_warnings: bool) -> Self {
    let level = if logs_warnings { LogLevel::Info } else { LogLevel::Error };
    let mut deployer = Deployer::default();
    for number in 0..WALKS.1 {
      for path in [format!("/configured-{number}"), format!("/pool-{number}/*")] {
        deployer.deploy(Deploy { path, router: Self::pool(1), ..Deploy::default() }).expect("a valid deployment");
      }
    }
    let quiet = LoggerSpec::for_actor::<QuietLogger>(Props::new(|| QuietLogger));
    let setup = ActorSystemSetup::empty()
      .with_setup(DebugSettings::defaults().with_unhandled(unhandled).with_router_misconfiguration(misconfiguration))
      .with_setup(LoggingSettings::defaults().with_log_level(level))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![quiet]))
      .with_setup(deployer);
    let mut system = home.start(setup);
    let listened = Arc::new(Mutex::new(Seen::default()));
    let listener = system.function_ref("listener", {
      let listened = Arc::clone(&listened);
      move |_sender, message| {
        let text = |event: &dyn LogEvent| event.message().map(ToString::to_string).unwrap_or_default();
        let mut listened = listened.lock().unwrap();
        if let Some(event) = message.downcast_ref::<DebugEvent>() {
          listened.forwarded += i64::from(text(event).starts_with("unhandled message from "));
        } else if let Some(event) = message.downcast_ref::<Warning>() {
          listened.warned += i64::from(text(event).contains("should be a router, but code disagrees"));
        }
      }
    });
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DebugEvent>());
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<Warning>());
    let (notes, given) = (Arc::default(), Work::default());
    Self { home, system, notes, given, level, listened, _listener: listener, made: 0 }
  }

  fn pool(size: usize) -> DeployedRouter {
    DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, size))
  }

  fn start_loggers_again(&mut self) {
    let logger = self.system.actor_of(Props::new(|| QuietLogger));
    self.system.event_stream().start_default_loggers(&[logger], self.level).expect("the logger starts");
  }

  fn leave_unhandled(&mut self) {
    self.given.started += 1;
    self.given.left += 1;
    let actor = self.system.actor_of(HandlesNothing::props(&self.notes));
    actor.tell("nobody handles this", self.system.dead_letters());
  }

  fn create_actor(&mut self, in_code: bool, in_config: bool) {
    let name = format!("{}-{}", if in_config { "configured" } else { "plain" }, self.made);
    // Either the actor itself or the one routee of its router.
    self.given.started += 1;
    let props = HandlesNothing::props(&self.notes);
    let props = if in_code { props.with_router(RouterConfig::new(PoolKind::RoundRobin, 1)) } else { props };
    self.system.actor_of_named(props, name.as_str()).expect("the actor is created whatever the deployment says");
  }

  fn create_pool(&mut self) {
    self.given.started += ROUTEES;
    let props = HandlesNothing::props(&self.notes).with_router(RouterConfig::new(PoolKind::RoundRobin, ROUTEES));
    self.system.actor_of_named(props, format!("pool-{}", self.made).as_str()).expect("the pool is created");
  }

  /// Lets the system do all that a step has given it.
  fn settle(&mut self) {
    self.made += 1;
    match self.home {
      | Home::Test => self.system.run_until_idle(),
      | Home::System => self.notes.await_work(self.given),
    }
  }
}

#[derive(Default)]
struct DebugDriver {
  home: Home,
  scene: Option<Scene>,
  seen: Seen,
  trail: Rc<RefCell<Trail>>,
  actions: Rc<RefCell<BTreeSet<String>>>,
}

fn picked(step: &dyn StepView, name: &str) -> Result<bool> {
  let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("a walk picks `{name}`")))?;
  Ok(bool::deserialize(pick.clone())?)
}

impl ReplayDriver for DebugDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The system gets the call of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.actions.borrow_mut().insert(action.to_string());
    if action == "init" {
      let (unhandled, misconfiguration) = (picked(step, "unhandled")?, picked(step, "misconfiguration")?);
      self.scene = Some(Scene::new(self.home, unhandled, misconfiguration, picked(step, "logsWarnings")?));
      self.seen = Seen::default();
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    *scene.listened.lock().unwrap() = Seen::default();
    match action {
      | "startLoggersAgain" => scene.start_loggers_again(),
      | "leaveUnhandled" | "mutantForwardsWithoutTheSetting" | "mutantForwardsTwice" => scene.leave_unhandled(),
      | "createActor" => scene.create_actor(picked(step, "inCode")?, picked(step, "inConfig")?),
      | "mutantWarnsWithoutTheSetting" => scene.create_actor(false, true),
      | "mutantWarnsOfARouterInCode" => scene.create_actor(true, true),
      | "createPool" | "mutantPoolIsNotChecked" => scene.create_pool(),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    scene.settle();
    self.seen = mem::take(&mut *scene.listened.lock().unwrap());
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Compared::observed(self.seen, &self.trail))
  }
}

impl Driver for DebugDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<DebugDriver> for Compared<Seen> {
  fn from_driver(driver: &DebugDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step` on systems of `home`. Returns the actions they took and where they left the model.
fn replay(home: Home, step: &str, mode: ReplayMode) -> (BTreeSet<String>, Differences) {
  let driver = DebugDriver { home, ..DebugDriver::default() };
  let (trail, actions) = (Rc::clone(&driver.trail), Rc::clone(&driver.actions));
  let config = Config {
    test_name: format!("{MODULE}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODULE.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x677".to_string(),
    },
  };
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("`{step}` stopped the replay on {home:?}: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "`{step}`: every step of every walk is replayed");
  (actions.take(), differences)
}

fn assert_matches_the_model(home: Home, mode: ReplayMode) {
  let (actions, differences) = replay(home, "step", mode);
  assert_eq!(differences, Differences::new(), "the system of {home:?} leaves the model");
  let expected = ["init", "startLoggersAgain", "leaveUnhandled", "createActor", "createPool"];
  assert_eq!(actions, expected.map(String::from).into());
}

/// The system leaves each broken model at its own step, with exactly this count.
fn assert_rejects_each_mutant(home: Home, mode: ReplayMode) {
  for (mutant, field, model, system) in [
    ("mutantForwardsWithoutTheSetting", "forwarded", "1", "0"),
    ("mutantForwardsTwice", "forwarded", "2", "1"),
    ("mutantWarnsWithoutTheSetting", "warned", "1", "0"),
    ("mutantWarnsOfARouterInCode", "warned", "1", "0"),
    ("mutantPoolIsNotChecked", "warned", "0", "2"),
  ] {
    let (_, differences) = replay(home, &format!("{mutant}Step"), mode);
    assert_eq!(differences, differences_after(mutant, &[(field, model, system)]), "{home:?}");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_debug_settings_match_the_model() {
  for home in Home::ALL {
    assert_matches_the_model(home, mode_of_the_run());
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_debug_settings_reject_each_mutant() {
  for home in Home::ALL {
    assert_rejects_each_mutant(home, mode_of_the_run());
  }
}

#[test]
fn the_debug_settings_match_the_cached_walks() {
  assert_matches_the_model(Home::Test, ReplayMode::Cache);
}

#[test]
fn the_debug_settings_reject_each_cached_mutant() {
  assert_rejects_each_mutant(Home::Test, ReplayMode::Cache);
}

#[test]
fn the_debug_settings_match_the_cached_walks_on_threads_that_nobody_drives() {
  assert_matches_the_model(Home::System, ReplayMode::Cache);
}

#[test]
fn the_debug_settings_reject_each_cached_mutant_on_threads_that_nobody_drives() {
  assert_rejects_each_mutant(Home::System, ReplayMode::Cache);
}
