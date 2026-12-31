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

//! Replays `specs/interface/materializer_guardian_failure_contract.qnt` on real actor systems (#3864).
//!
//! A deployment or an attribute names a dispatcher that no system registers. Every caller runs on a thread of its own,
//! so that the replay sees whether it still waits after the guardian has ended.

use std::{
  sync::{
    mpsc::{self, Receiver, RecvTimeoutError},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    deploy::{Deployer, DeploymentSection},
    error::ActorCreationError,
    logging::LogLevel,
    setup::ActorSystemSetup,
  },
  pattern::AskError,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  materializer::{MaterializerSettings, StreamMaterializer, SystemMaterializer, SystemMaterializerError},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  gated_executor::GatedExecutor,
  log_records::LogRecords,
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
  system_materializer_guardian_mbt_test::{dilated, wait_until},
};

const SPEC: &str = "specs/interface/materializer_guardian_failure_contract.qnt";

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("anUnregisteredDispatcherStopsTheGuardianTest", 4),
  ("theRestartStopsEveryMaterializerTest", 5),
  ("aStoppedGuardianTurnsCallersAwayTest", 7),
  ("theStartTimesOutTest", 3),
  ("byHandTheCallerGetsTheRefusalTest", 4),
  ("byHandTheStartIsRefusedTest", 3),
];

const MUTANTS: &[(&str, &str)] = &[
  // The behavior before #3864: the guardian answers with the refusal and goes on.
  ("mutantAnswersTheRefusalTest", "step 2 Create.caller: expected {\"tag\":\"Refused\"}, got {\"tag\":\"Waiting\"}"),
  // The restart does not get past the promise that is completed already.
  ("mutantSurvivesTheRestartTest", "step 2 Create.guardian: expected {\"tag\":\"Running\"}, got {\"tag\":\"Stopped\"}"),
  // `/system` restarts the guardian before it stops it.
  (
    "mutantStopsWithoutARestartTest",
    "step 2 Create.logged: expected [{\"tag\":\"NotConfigured\"}], \
     got [{\"tag\":\"NotConfigured\"},{\"tag\":\"AlreadyCompleted\"}]",
  ),
  // The restart stops every child of the guardian.
  ("mutantKeepsTheDefaultTest", "step 2 Create.defaultRuns: expected true, got false"),
  ("mutantKeepsTheAdditionalTest", "step 3 Create.additional: expected 1, got 0"),
  // Nobody tells the caller that the guardian has ended.
  ("mutantTellsTheCallerTest", "step 2 Create.caller: expected {\"tag\":\"TurnedAway\"}, got {\"tag\":\"Waiting\"}"),
  (
    "mutantWaitsForTheStoppedTest",
    "step 4 Create.caller: expected {\"tag\":\"Waiting\"}, got {\"tag\":\"TurnedAway\"}",
  ),
  // The behavior before #3864: the start of the system learns why it fails.
  (
    "mutantAnswersTheStartTest",
    "step 1 StartSystem.caller: expected {\"tag\":\"Refused\"}, got {\"tag\":\"TimedOut\"}",
  ),
  // By hand the guardian takes no part in the refusal, so the default materializer runs on.
  ("mutantStopsByHandTest", "step 2 Create.defaultRuns: expected false, got true"),
];

/// Long enough for a start on a busy machine, and short enough to wait for in a walk.
const CREATION_TIMEOUT: Duration = Duration::from_secs(2);

const UNREGISTERED: &str = "missing-stream-dispatcher";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Host {
  Threads,
  ByHand,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Dispatcher {
  Registered,
  Unregistered,
}

/// What the last call for a materializer does, or what it gave.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Caller {
  NoCall,
  Waiting,
  Materializer,
  TimedOut,
  TurnedAway,
  Refused,
}

impl Caller {
  fn of(refusal: &SystemMaterializerError) -> Self {
    match refusal {
      | SystemMaterializerError::TimedOut(_) => Self::TimedOut,
      | SystemMaterializerError::Ask(AskError::AskTimedOut(cause)) => {
        if cause.message().contains("had already been terminated") {
          Self::TurnedAway
        } else {
          Self::TimedOut
        }
      },
      | SystemMaterializerError::Supervisor(ActorCreationError::Configuration(_)) => Self::Refused,
      | other => panic!("unexpected refusal {other:?}"),
    }
  }

  /// A system that does not start says so by a panic.
  fn of_failed_start(message: &str) -> Self {
    if message.contains("/system/Materializers did not answer within") {
      Self::TimedOut
    } else if message.contains(&format!("Dispatcher [{UNREGISTERED}] not configured for path")) {
      Self::Refused
    } else {
      panic!("unexpected end of the start: {message}")
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Guardian {
  NotStarted,
  Running,
  Stopped,
}

/// A failure of the guardian that `/system` logs.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Failure {
  NotConfigured,
  AlreadyCompleted,
}

impl Failure {
  fn of(message: &str) -> Self {
    if message.contains(&format!("Dispatcher [{UNREGISTERED}] not configured for path")) {
      Self::NotConfigured
    } else if message.contains("Promise already completed.") {
      Self::AlreadyCompleted
    } else {
      panic!("unexpected failure of the guardian: {message}")
    }
  }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  caller: Caller,
  guardian: Guardian,
  default_runs: bool,
  additional: usize,
  logged: Vec<Failure>,
}

/// The setup of a system in which a `StreamSupervisor` that the guardian starts first runs on `dispatcher`.
fn setup_on(setup: ActorSystemSetup, dispatcher: Dispatcher) -> ActorSystemSetup {
  let limit = MaterializerSettings::defaults().with_creation_timeout(dilated(CREATION_TIMEOUT));
  let setup = setup.with_setup(limit);
  match dispatcher {
    | Dispatcher::Registered => setup,
    | Dispatcher::Unregistered => {
      let section = DeploymentSection { dispatcher: UNREGISTERED.into(), ..DeploymentSection::empty() };
      setup.with_setup(Deployer::from_sections([("/Materializers/*".to_string(), section)]).expect("a deployment"))
    },
  }
}

/// A system that has started.
struct Started {
  system: ActorSystem,
  materializers: Arc<SystemMaterializer>,
  guardian: ActorRef,
  records: LogRecords,
}

impl Started {
  fn new(mut system: ActorSystem) -> Self {
    let records = LogRecords::attach(&mut system);
    let materializers = SystemMaterializer::get(&system);
    let supervisor = materializers.materializer().supervisor().expect("supervisor").actor_ref().path();
    let guardian = system.resolve_actor_ref(&supervisor.parent());
    Self { system, materializers, guardian, records }
  }

  fn logged(&self) -> Vec<Failure> {
    let of_guardian = |source: &str| source.ends_with("/system/Materializers");
    let records = self.records.all().into_iter();
    records
      .filter(|record| record.level == LogLevel::Error && of_guardian(&record.source))
      .map(|record| Failure::of(&record.message))
      .collect()
  }

  /// Whether the guardian has ended and `/system` has logged all that it does.
  fn has_lost_its_guardian(&self) -> bool {
    self.guardian.is_terminated() && self.logged().last() == Some(&Failure::AlreadyCompleted)
  }
}

type Created = Result<StreamMaterializer, SystemMaterializerError>;

struct World {
  host: Host,
  started: Option<Started>,
  has_failed_to_start: bool,
  caller: Caller,
  /// The call that waits for the guardian. Without `GiveUp` it ends by itself at the creation timeout.
  call: Option<Receiver<Created>>,
  additional: Vec<StreamMaterializer>,
}

impl World {
  fn new(host: Host) -> Self {
    let (caller, additional) = (Caller::NoCall, Vec::new());
    Self { host, started: None, has_failed_to_start: false, caller, call: None, additional }
  }

  fn start_system(&mut self, dispatcher: Dispatcher) {
    let setup = match self.host {
      | Host::Threads => GatedExecutor::new().setup(),
      | Host::ByHand => ActorSystemSetup::empty(),
    };
    let setup = setup_on(setup, dispatcher);
    let start = move || ActorSystem::with_setup("MaterializerGuardianFailure", Arc::new(ChannelBoundary::new()), setup);
    match thread::spawn(start).join() {
      | Ok(system) => {
        self.started = Some(Started::new(system));
        self.caller = Caller::Materializer;
      },
      | Err(panic) => {
        self.has_failed_to_start = true;
        self.caller = Caller::of_failed_start(panic.downcast_ref::<String>().expect("a panic message"));
      },
    }
  }

  fn create(&mut self, dispatcher: Dispatcher) {
    let started = self.started.as_ref().expect("a started system");
    let was_stopped = started.guardian.is_terminated();
    let materializers = Arc::clone(&started.materializers);
    let (returned, result) = mpsc::channel();
    thread::spawn(move || {
      let created = match dispatcher {
        | Dispatcher::Registered => materializers.create_additional_system_materializer(),
        | Dispatcher::Unregistered => {
          let missing = Attributes::none().and_attribute(DispatcherAttribute::new(UNREGISTERED));
          materializers.create_additional_system_materializer_with_attributes(missing)
        },
      };
      // A walk that ends while the caller waits has nobody left to hear of it.
      drop(returned.send(created));
    });
    self.caller = Caller::Waiting;
    self.call = Some(result);
    if self.host == Host::Threads && dispatcher == Dispatcher::Unregistered && !was_stopped {
      self.await_the_failure();
    } else {
      self.receive();
    }
  }

  /// Waits until the guardian has ended, and notes whether its caller has heard of it.
  fn await_the_failure(&mut self) {
    let started = self.started.as_ref().expect("a started system");
    let call = self.call.as_ref().expect("a call");
    let mut returned = None;
    let limit = dilated(CREATION_TIMEOUT / 4);
    match call.recv_timeout(limit) {
      | Ok(created) => returned = Some(created),
      | Err(RecvTimeoutError::Timeout) => {
        wait_until(|| started.has_lost_its_guardian(), "the guardian ends after its failed restart");
      },
      | Err(RecvTimeoutError::Disconnected) => panic!("the caller does not panic"),
    }
    if let Some(created) = returned {
      self.note(created);
    }
  }

  /// Notes how the call ends.
  fn receive(&mut self) {
    let call = self.call.as_ref().expect("a call");
    let created = call.recv_timeout(dilated(CREATION_TIMEOUT * 5)).expect("the call ends");
    self.note(created);
  }

  fn note(&mut self, created: Created) {
    self.call = None;
    self.caller = match created {
      | Ok(materializer) => {
        self.additional.push(materializer);
        Caller::Materializer
      },
      | Err(refusal) => Caller::of(&refusal),
    };
  }

  fn seen(&self) -> Seen {
    let additional = self.additional.iter().filter(|materializer| !materializer.is_shutdown()).count();
    let (guardian, default_runs, logged) = match &self.started {
      | Some(started) => {
        let guardian = if started.guardian.is_terminated() { Guardian::Stopped } else { Guardian::Running };
        (guardian, !started.materializers.materializer().is_shutdown(), started.logged())
      },
      | None if self.has_failed_to_start => (Guardian::Stopped, false, Vec::new()),
      | None => (Guardian::NotStarted, false, Vec::new()),
    };
    Seen { caller: self.caller, guardian, default_runs, additional, logged }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    if let Some(started) = &mut self.started {
      drop(started.system.terminate_and_run());
    }
  }
}

#[derive(Default)]
struct GuardianFailure(Option<World>);

impl ReplayDriver for GuardianFailure {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(World::new(pick(step, "host")));
      return Ok(());
    }
    let world = self.0.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "StartSystem" => world.start_system(pick(step, "dispatcher")),
      | "Create" => world.create(pick(step, "dispatcher")),
      | "GiveUp" => world.receive(),
      | "Idle" => {},
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("`Init` comes first").seen())
  }
}

impl Driver for GuardianFailure {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<GuardianFailure> for Seen {
  fn from_driver(driver: &GuardianFailure) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn materializer_guardian_failure_replays_all_runs() {
  replay_mbt(SPEC, RUNS, GuardianFailure::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn materializer_guardian_failure_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, GuardianFailure::default);
}
