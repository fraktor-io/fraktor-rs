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

//! Replays crates/actor-typed/kernel/specs/interface/actor_context_system_stub_contract.qnt (#1363) on
//! `BehaviorTestKit`: an actor, its child and the test read `ActorContext::system`, and each reading and the
//! system itself must be those of the spec after every step.

use std::{
  io,
  sync::{Arc, Mutex, PoisonError},
};

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Serialize};

use crate::walks::{Recorder, Walks, SAMPLES, SEED};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/actor_context_system_stub_contract.qnt";
const STEPS: usize = 8;

/// The configuration of a test, as a typed setup.
#[derive(Debug)]
struct Custom;

impl Setup for Custom {}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum ModelConfig {
  DefaultReference,
  CustomConfig,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct ModelAddress {
  protocol: String,
  system: String,
  local: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct ModelSettings {
  name: String,
  config: ModelConfig,
}

/// What a reader of a system gets.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
struct View {
  name: String,
  address: ModelAddress,
  path: String,
  settings: ModelSettings,
  terminated: bool,
}

impl View {
  fn of(system: &dyn ActorSystemView) -> Self {
    let (address, settings) = (system.address(), system.settings());
    Self {
      name: system.name().to_owned(),
      address: ModelAddress {
        protocol: address.protocol().to_owned(),
        system: address.system().to_owned(),
        local: address.has_local_scope(),
      },
      path: system.path().to_string_without_address(),
      settings: ModelSettings {
        name: settings.name().to_owned(),
        config: settings.setup().get::<Custom>().map_or(ModelConfig::DefaultReference, |_| ModelConfig::CustomConfig),
      },
      terminated: system.is_terminated(),
    }
  }
}

/// The last reading of the system.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Option<View>>>);

impl Seen {
  fn read(&self, system: &dyn ActorSystemView) {
    *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(View::of(system));
  }

  fn last(&self) -> Option<View> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).clone()
  }
}

enum Command {
  Read,
  SpawnChild(ActorRef<ActorRef<Command>>),
  Stop,
}

/// Reads its system in its setup, and again when it is told to.
fn reader(seen: Seen) -> Behavior<Command> {
  Behaviors::setup(move |context: &mut dyn ActorContext<Command>| {
    seen.read(context.system());
    let seen = seen.clone();
    Behaviors::receive(move |context, command| match command {
      | Command::Read => {
        seen.read(context.system());
        Behaviors::same()
      },
      | Command::SpawnChild(reply_to) => {
        reply_to.tell(context.spawn_anonymous(reader(seen.clone())));
        Behaviors::same()
      },
      | Command::Stop => Behaviors::stopped(),
    })
  })
}

struct Running {
  given: ModelConfig,
  kit: BehaviorTestKit<Command>,
  child: Option<ActorRef<Command>>,
  seen: Seen,
}

impl Running {
  fn start(given: ModelConfig) -> Self {
    let seen = Seen::default();
    let kit = match given {
      | ModelConfig::DefaultReference => BehaviorTestKit::new(reader(seen.clone())),
      | ModelConfig::CustomConfig => {
        BehaviorTestKit::with_setup(reader(seen.clone()), "testkit", ActorSystemSetup::empty().with_setup(Custom))
      },
    };
    Self { given, kit, child: None, seen }
  }

  fn spawn_child(&mut self) {
    let children = TestInbox::new();
    self.kit.run(Command::SpawnChild(children.actor_ref().clone()));
    self.child = Some(children.receive_message());
  }

  /// The test reads the system of an actor that has stopped.
  fn read(&mut self) {
    if self.kit.is_alive() {
      self.kit.run(Command::Read);
    } else {
      self.seen.read(self.kit.context().system());
    }
  }
}

/// What the readers and the test see.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  given: ModelConfig,
  system: View,
  seen: Option<View>,
  actor_alive: bool,
  child_spawned: bool,
}

#[derive(Default)]
struct SystemOfTheTestKit {
  running: Option<Running>,
}

impl SystemOfTheTestKit {
  fn running(&mut self) -> Result<&mut Running> {
    Ok(self.running.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?)
  }
}

impl ReplayDriver for SystemOfTheTestKit {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        let config = step.nondet_pick("config").ok_or_else(|| io::Error::other("the step picks no `config`"))?;
        self.running = Some(Running::start(ModelConfig::deserialize(config.clone())?));
      },
      | "readSystemFromContext" | "mutantReadsPekkoProtocol" => self.running()?.read(),
      | "spawnChildAndReadSystem" | "mutantChildReadsDefaultSettings" => self.running()?.spawn_child(),
      | "readSystemFromChildKit" => {
        let running = self.running()?;
        let child = running.child.as_ref().ok_or_else(|| io::Error::other("the walk has spawned no child"))?;
        running.kit.child_test_kit(child).run(Command::Read);
      },
      | "terminateSystem" | "mutantTerminateClearsAddress" => self.running()?.kit.context().system().terminate(),
      | "closeSystem" | "mutantCloseRevivesSystem" => self.running()?.kit.context().system().close(),
      | "stopActor" => self.running()?.kit.run(Command::Stop),
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SystemOfTheTestKit {
  type State = Observed;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SystemOfTheTestKit> for Observed {
  fn from_driver(driver: &SystemOfTheTestKit) -> Result<Self> {
    let running = driver.running.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Self {
      given: running.given,
      system: View::of(running.kit.context().system()),
      seen: running.seen.last(),
      actor_alive: running.kit.is_alive(),
      child_spawned: running.child.is_some(),
    })
  }
}

/// Replays the walks of the action `step` of the spec.
fn replay(step: &str, mode: ReplayMode) -> Walks {
  let (recorder, walks) = Recorder::over(SystemOfTheTestKit::default());
  let config = Config {
    test_name: format!("actor_context_system_stub {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let outcome = if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, recorder)
  } else {
    run_test(recorder, config)
  };
  walks.finish(outcome)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let walks = replay("step", mode);
  assert!(walks.divergences.is_empty(), "the test kit diverges at {:?}", walks.divergences);
  let actions = [
    "init",
    "readSystemFromContext",
    "spawnChildAndReadSystem",
    "readSystemFromChildKit",
    "terminateSystem",
    "closeSystem",
    "stopActor",
  ];
  assert_eq!(walks.actions, actions.map(str::to_owned).into(), "the walks take every action");
}

/// Each broken model must part from the test kit at its own step alone: in what the actor or its child reads,
/// or in the system that the test ends.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  for (walk, mutant, field) in [
    ("mutantStepReadsPekkoProtocol", "mutantReadsPekkoProtocol", "seen"),
    ("mutantStepChildReadsDefaultSettings", "mutantChildReadsDefaultSettings", "seen"),
    ("mutantStepTerminateClearsAddress", "mutantTerminateClearsAddress", "system"),
    ("mutantStepCloseRevivesSystem", "mutantCloseRevivesSystem", "system"),
  ] {
    let divergence = (mutant.to_owned(), vec![field.to_owned()]);
    assert_eq!(replay(walk, mode).divergences, [divergence].into(), "{walk} parts at `{mutant}` in `{field}`");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_context_system_stub_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_context_system_stub_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn actor_context_system_stub_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn actor_context_system_stub_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

#[test]
fn child_spawned_after_the_end_reads_the_ended_system() {
  let mut running = Running::start(ModelConfig::CustomConfig);
  let before = running.seen.last().expect("the actor reads its system in its setup");
  assert!(!before.terminated);

  running.kit.context().system().terminate();
  running.spawn_child();
  assert_eq!(running.seen.last(), Some(View { terminated: true, ..before }));
}
