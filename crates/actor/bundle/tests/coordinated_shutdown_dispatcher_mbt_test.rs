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

//! Replays `specs/interface/coordinated_shutdown_dispatcher_contract.qnt` against the real
//! `CoordinatedShutdown` + `ActorSystem` pool (#2608).

use std::future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  CoordinatedShutdownConfig, CoordinatedShutdownId, CoordinatedShutdownSettings, ShutdownPhaseConfig, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Driver, Result as QuintResult, State, Step};
use serde::Deserialize;

const SPEC: &str = "specs/interface/coordinated_shutdown_dispatcher_contract.qnt";
const SYSTEM_NAME: &str = "ShutdownDispatcherMbt";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Dispatcher {
  Default,
  Internal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum PhaseState {
  Idle,
  Running,
  TimedOut,
  Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum OptDispatcher {
  None,
  Some(Dispatcher),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  default_blocked: bool,
  phase_state: PhaseState,
  ran_on: OptDispatcher,
}

struct Blocker {
  entered: Arc<Mutex<mpsc::Sender<()>>>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl Actor for Blocker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let _ = self.entered.lock().unwrap().send(());
    let _ = self.release.lock().unwrap().recv();
    Ok(())
  }
}

struct ShutdownDispatcherDriver {
  alias_internal_to_default: bool,
  system: Option<ActorSystem>,
  release_blocker: Option<mpsc::Sender<()>>,
  task_thread_rx: Option<mpsc::Receiver<String>>,
  after_timeout_rx: Option<mpsc::Receiver<()>>,
  observed_phase: PhaseState,
  observed_ran_on: OptDispatcher,
  observed_blocked: bool,
}

impl ShutdownDispatcherDriver {
  fn new(alias_internal_to_default: bool) -> Self {
    Self {
      alias_internal_to_default,
      system: None,
      release_blocker: None,
      task_thread_rx: None,
      after_timeout_rx: None,
      observed_phase: PhaseState::Idle,
      observed_ran_on: OptDispatcher::None,
      observed_blocked: false,
    }
  }

  fn reset(&mut self) {
    if let Some(release) = self.release_blocker.take() {
      let _ = release.send(());
    }
    self.system = None;
    self.task_thread_rx = None;
    self.after_timeout_rx = None;
    self.observed_phase = PhaseState::Idle;
    self.observed_ran_on = OptDispatcher::None;
    self.observed_blocked = false;

    let one_thread = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap()));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread, Throughput::new(5));
    let mut config = CoordinatedShutdownConfig::default();
    config.phases.insert(
      "service-stop".to_owned(),
      ShutdownPhaseConfig {
        depends_on: ["service-requests-done".to_owned()].into(),
        timeout: Some(TestTimeFactor::from_env().dilated(Duration::from_millis(40))),
        recover: Some(true),
        enabled: Some(true),
      },
    );
    let settings = CoordinatedShutdownSettings::try_from(config).expect("valid config");
    let mut setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers)
      .with_setup(settings);
    if self.alias_internal_to_default {
      let mut dispatch_settings = DispatchSettings::default();
      dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
      setup = setup.with_setup(dispatch_settings);
    }
    self.system = Some(ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup));
  }
}

impl Drop for ShutdownDispatcherDriver {
  fn drop(&mut self) {
    if let Some(release) = self.release_blocker.take() {
      let _ = release.send(());
    }
  }
}

impl State<ShutdownDispatcherDriver> for ModelState {
  fn from_driver(driver: &ShutdownDispatcherDriver) -> QuintResult<Self> {
    Ok(Self {
      default_blocked: driver.observed_blocked,
      phase_state: driver.observed_phase,
      ran_on: driver.observed_ran_on,
    })
  }
}

impl Driver for ShutdownDispatcherDriver {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> QuintResult {
    match step.action_taken.as_str() {
      | "init" | "initWith" => self.reset(),
      | "blockDefault" => {
        let system = self.system.as_mut().expect("system initialized");
        let (entered, has_entered) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let entered = Arc::new(Mutex::new(entered));
        let released = Arc::new(Mutex::new(released));
        let blocker = system
          .actor_of(Props::new(move || Blocker { entered: Arc::clone(&entered), release: Arc::clone(&released) }));
        blocker.tell("block", system.dead_letters());
        has_entered
          .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
          .expect("blocker holds the single default thread");
        self.release_blocker = Some(release);
        self.observed_blocked = true;
      },
      | "unblockDefault" => {
        if let Some(release) = self.release_blocker.take() {
          let _ = release.send(());
        }
        self.observed_blocked = false;
      },
      | "startShutdown" => {
        let system = self.system.as_mut().expect("system initialized");
        let (tx, rx) = mpsc::channel();
        let (after_tx, after_rx) = mpsc::channel();
        let co = system.register_extension(&CoordinatedShutdownId).expect("extension");
        co.add_task("service-stop", "mbt-task", move || {
          let _ = tx.send(thread::current().name().unwrap_or("").to_string());
          Box::pin(future::pending())
        })
        .expect("task added");
        co.add_task("before-cluster-shutdown", "mbt-after", move || {
          let _ = after_tx.send(());
          future::ready(Ok(()))
        })
        .expect("task added");
        drop(co.run(UnknownReason));
        self.task_thread_rx = Some(rx);
        self.after_timeout_rx = Some(after_rx);
      },
      | "fireTimeout" => {},
      | "driveShutdown" => {
        if self.observed_phase == PhaseState::Idle {
          let rx = self.task_thread_rx.as_ref().expect("shutdown started");
          let name = rx
            .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_millis(500)))
            .map_err(|_| io::Error::other("shutdown task stalled on blocked dispatcher"))?;
          let internal_prefix = format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-");
          self.observed_ran_on = if name.starts_with(&internal_prefix) {
            OptDispatcher::Some(Dispatcher::Internal)
          } else {
            OptDispatcher::Some(Dispatcher::Default)
          };
          self.observed_phase = PhaseState::Running;
        } else if self.observed_phase == PhaseState::Running {
          let rx = self.after_timeout_rx.as_ref().expect("shutdown started");
          rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2)))
            .map_err(|_| io::Error::other("phase timeout stalled on blocked dispatcher"))?;
          self.observed_phase = PhaseState::TimedOut;
        }
      },
      | "completePhase" => {
        self.observed_phase = PhaseState::Done;
      },
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn coordinated_shutdown_dispatcher_matches_quint_spec() {
  let config = Config {
    test_name: "coordinated_shutdown_dispatcher".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("coordinated_shutdown_dispatcher".into()),
      init: None,
      step: None,
      max_samples: Some(20),
      max_steps: Some(8),
      seed: "0x2608".into(),
    },
  };
  run_test(ShutdownDispatcherDriver::new(false), config).expect("CoordinatedShutdown dispatcher must match Quint spec");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn coordinated_shutdown_dispatcher_rejects_default_dispatcher_mutant() {
  let config = Config {
    test_name: "coordinated_shutdown_dispatcher_mutant".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some("coordinated_shutdown_dispatcher".into()),
      init: None,
      step: None,
      max_samples: Some(20),
      max_steps: Some(8),
      seed: "0x2608".into(),
    },
  };
  let err = run_test(ShutdownDispatcherDriver::new(true), config)
    .expect_err("mutant running shutdown on default dispatcher must diverge");
  let msg = format!("{err:?}");
  assert!(
    msg.contains("shutdown task stalled on blocked dispatcher") || msg.contains("Default") || msg.contains("ran_on"),
    "expected stall or ran_on divergence on default-dispatcher mutant, got: {msg}"
  );
}
