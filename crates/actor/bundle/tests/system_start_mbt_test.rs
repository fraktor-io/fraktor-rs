// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/system_start_contract.qnt` on real actor systems, whose logger
//! asks `/user` before it answers the start. Each walk runs on a system that its caller drives and on
//! one with pools.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::rc::Rc;
use std::result::Result as StdResult;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{InitializeLogger, LoggerInitialized, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, ActorIdentity, Identify, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const NAME: &str = "SystemStartMbt";

/// A logger that answers the start at once, or after `/user` has answered it.
struct AskingLogger {
  asks: bool,
  creator: Option<ActorRef>,
  answered: Arc<AtomicBool>,
}

impl Actor for AskingLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> StdResult<(), ActorError> {
    if message.is::<InitializeLogger>() {
      if self.asks {
        self.creator = Some(context.sender());
        context.actor_selection_from_string("/user").tell(Identify::new("user"), context.self_ref());
      } else {
        context.tell(&context.sender(), LoggerInitialized);
      }
    } else if message.is::<ActorIdentity>() {
      self.answered.store(true, Ordering::SeqCst);
      if let Some(creator) = self.creator.take() {
        context.tell(&creator, LoggerInitialized);
      }
    }
    Ok(())
  }
}

struct GivenUser;

impl Actor for GivenUser {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> StdResult<(), ActorError> {
    Ok(())
  }
}

#[derive(Clone, Copy)]
struct Settings {
  given: bool,
  asks: bool,
  logs_dead_letters: bool,
}

struct Scene {
  settings: Settings,
  system: Option<ActorSystem>,
  answered: Arc<AtomicBool>,
}

impl Scene {
  fn new(settings: Settings) -> Self {
    Self { settings, system: None, answered: Arc::default() }
  }

  fn start(&mut self, pooled: bool) {
    let (asks, answered) = (self.settings.asks, Arc::clone(&self.answered));
    let logger = Props::new(move || AskingLogger { asks, creator: None, answered: Arc::clone(&answered) });
    let limit = if self.settings.logs_dead_letters { DeadLetterLogLimit::Unlimited } else { DeadLetterLogLimit::Off };
    let mut setup = ActorSystemSetup::empty()
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::for_actor::<AskingLogger>(logger)]))
      .with_setup(DeadLetterSettings::new(limit, None));
    if pooled {
      let pool = || Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
      let dispatchers = Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, pool(), Throughput::new(5))
        .with_executor(INTERNAL_DISPATCHER_ID, pool(), Throughput::new(5));
      setup = setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    }
    let boundary = Arc::new(ChannelBoundary::new());
    self.system = if self.settings.given {
      ActorSystem::try_with_guardian_init(NAME, Some(boundary), setup, Props::new(|| GivenUser), |_| Ok(())).ok()
    } else {
      ActorSystem::try_with_setup(NAME, boundary, setup).ok()
    };
  }

  fn seen(&self) -> Seen {
    let path = ActorPath::from_string(&format!("fraktor://{NAME}/system/deadLetterListener")).expect("a valid path");
    let system = self.system.as_ref();
    Seen {
      started: system.is_some(),
      answered: self.answered.load(Ordering::SeqCst),
      // A path without an actor gives another reference each time.
      listens: system.is_some_and(|system| system.resolve_actor_ref(&path) == system.resolve_actor_ref(&path)),
      ended: system.is_some_and(|system| system.when_terminated().is_completed()),
    }
  }
}

/// What a user can see, as the model's `Seen` names it.
#[derive(Debug, Deserialize)]
struct Seen {
  started: bool,
  answered: bool,
  listens: bool,
  ended: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("started", self.started.to_string()),
      ("answered", self.answered.to_string()),
      ("listens", self.listens.to_string()),
      ("ended", self.ended.to_string()),
    ]
  }
}

struct StartDriver {
  pooled: bool,
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  actions: Rc<RefCell<BTreeSet<String>>>,
}

impl StartDriver {
  fn new(pooled: bool) -> Self {
    Self { pooled, scene: None, trail: Rc::default(), actions: Rc::default() }
  }
}

impl ReplayDriver for StartDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The system gets the calls of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    let again = action == "terminate" && self.scene.as_ref().is_some_and(|scene| scene.seen().ended);
    self.actions.borrow_mut().insert(if again { "terminate again" } else { action }.to_string());
    if action == "init" {
      let picked = |name: &str| -> Result<bool> {
        let pick = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("a walk picks `{name}`")))?;
        Ok(bool::deserialize(pick.clone())?)
      };
      let settings =
        Settings { given: picked("given")?, asks: picked("asks")?, logs_dead_letters: picked("logsDeadLetters")? };
      self.scene = Some(Scene::new(settings));
      return Ok(());
    }
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    match action {
      | "start" | "mutantGivenUserStartsLast" | "mutantStartWaitsForNoLogger" | "mutantListenerAlwaysStarts" => {
        scene.start(self.pooled);
      },
      | "terminate" => {
        let system = scene.system.as_mut().ok_or_else(|| io::Error::other("the start has failed"))?;
        drop(system.terminate_and_run());
      },
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen(), &self.trail))
  }
}

impl Driver for StartDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<StartDriver> for Compared<Seen> {
  fn from_driver(driver: &StartDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step`. Returns the actions they took and where they left the model.
fn replay(step: &str, pooled: bool) -> (BTreeSet<String>, Differences) {
  let driver = StartDriver::new(pooled);
  let (trail, actions) = (Rc::clone(&driver.trail), Rc::clone(&driver.actions));
  let config = Config {
    test_name: format!("system_start {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/interface/system_start_contract.qnt".to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(60),
      max_steps: Some(3),
      seed: "0x2446".to_string(),
    },
  };
  let played = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("system_start_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => run_test(driver, config),
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (actions.take(), differences)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_start_runs_the_guardians_before_the_loggers_mbt() {
  for pooled in [false, true] {
    let (actions, differences) = replay("step", pooled);
    assert_eq!(differences, Differences::new(), "pooled={pooled}: the system leaves the model");
    assert_eq!(actions, ["init", "start", "terminate", "terminate again"].map(String::from).into(), "pooled={pooled}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_start_rejects_each_mutant() {
  for pooled in [false, true] {
    let (_, differences) = replay("mutantGivenUserStartsLastStep", pooled);
    let found = [("started", "false", "true"), ("answered", "false", "true"), ("listens", "false", "true")];
    // The last field differs only in a system that has a listener.
    let expected: Differences = [&found[..], &found[..2]]
      .iter()
      .flat_map(|found| differences_after("mutantGivenUserStartsLast", found))
      .collect();
    assert_eq!(differences, expected, "pooled={pooled}");

    let (_, differences) = replay("mutantStartWaitsForNoLoggerStep", pooled);
    let found = [("answered", "false", "true")];
    assert_eq!(differences, differences_after("mutantStartWaitsForNoLogger", &found), "pooled={pooled}");

    let (_, differences) = replay("mutantListenerAlwaysStartsStep", pooled);
    let found = [("listens", "true", "false")];
    assert_eq!(differences, differences_after("mutantListenerAlwaysStarts", &found), "pooled={pooled}");
  }
}
