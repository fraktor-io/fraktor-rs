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

//! Model-based tests that replay `../kernel/specs/interface/router_resizer_start_contract.qnt` against real
//! `context.actor_of` pool router creation via `quint-connect` (#2650).

use core::result;
use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, io,
  rc::Rc,
  sync::{mpsc, Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, error::ActorCreationError, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, Props,
  },
  dispatch::{DispatcherConfig, DispatcherKind, Dispatchers},
  message::Message,
  routing::{
    router_config::{PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

const SPEC: &str = "../kernel/specs/interface/router_resizer_start_contract.qnt";
const SEED: &str = "0x2650";
const SAMPLES: usize = 40;
const STEPS: usize = 6;
const ROUTER_NAME: &str = "resizer-pool";

#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  name_taken: bool,
  last_spawn_result: String,
  last_reuse_result: String,
}

enum ParentCommand {
  SpawnPool { fail_on_held: bool, reply: mpsc::Sender<(bool, &'static str)> },
  ReuseName { reply: mpsc::Sender<(bool, &'static str)> },
}

struct ParentActor;

impl Actor for ParentActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Some(command) = message.downcast_ref::<ParentCommand>() else {
      return Ok(());
    };
    match command {
      | ParentCommand::SpawnPool { fail_on_held, reply } => {
        let head = HeadOfRoutee::default();
        let resizer = HeldMessageResizer { head: head.clone(), fail_on_held: *fail_on_held };
        let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
        let outcome = match context.actor_of(head.routee().with_router(config), ROUTER_NAME) {
          | Ok(_) => "ok",
          | Err(ActorCreationError::Configuration(_)) => "configuration-exception",
          | Err(other) => panic!("unexpected pool spawn error: {other:?}"),
        };
        let name_taken = context.child(ROUTER_NAME).is_some();
        reply.send((name_taken, outcome)).unwrap();
      },
      | ParentCommand::ReuseName { reply } => {
        let outcome = match context.actor_of(Props::empty(), ROUTER_NAME) {
          | Ok(_) => "ok",
          | Err(ActorCreationError::InvalidName(_)) => "name-taken",
          | Err(other) => panic!("unexpected reuse error: {other:?}"),
        };
        let name_taken = context.child(ROUTER_NAME).is_some();
        reply.send((name_taken, outcome)).unwrap();
      },
    }
    Ok(())
  }
}

struct IdleRoutee;

impl Actor for IdleRoutee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

/// The head of the pool, as its first routee sees it: nobody finds the pool by its path
/// before `RoutedActorCell.start` has returned (`dungeon/Children.scala:321, 348`).
#[derive(Clone, Default)]
struct HeadOfRoutee(Arc<Mutex<Option<ActorRef>>>);

impl HeadOfRoutee {
  /// A routee that runs as soon as it is created, and tells who its parent is.
  fn routee(&self) -> Props {
    let head = self.clone();
    Props::with_context(move |context| {
      *head.0.lock().unwrap() = Some(context.parent());
      IdleRoutee
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
  }
}

fn system_with_calling_thread(name: &str) -> ActorSystem {
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty().with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

struct HeldMessageResizer {
  head: HeadOfRoutee,
  fail_on_held: bool,
}

impl Resizer for HeldMessageResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> result::Result<bool, ActorError> {
    if message_counter == 0 {
      return Ok(true);
    }
    if self.fail_on_held {
      return Err(ActorError::message("resizer failed on held message"));
    }
    Ok(false)
  }

  fn resize(&self, _current_routees: &[Routee]) -> result::Result<i32, ActorError> {
    let head = self.head.0.lock().unwrap().clone().expect("the first routee has run");
    head.tell("held-message", head.no_sender());
    Ok(0)
  }
}

#[derive(Debug)]
struct Divergence {
  action: String,
  field: &'static str,
}

#[derive(Debug, Default)]
struct Walks {
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
  compared: BTreeSet<String>,
}

fn first_differing_field(expected: &ModelState, actual: &ModelState) -> Option<&'static str> {
  if expected.name_taken != actual.name_taken {
    return Some("nameTaken");
  }
  if expected.last_spawn_result != actual.last_spawn_result {
    return Some("lastSpawnResult");
  }
  if expected.last_reuse_result != actual.last_reuse_result {
    return Some("lastReuseResult");
  }
  None
}

impl Walks {
  fn compare(&mut self, model: &ModelState, real: &ModelState) {
    if self.diverged {
      return;
    }
    self.compared.insert(self.action.clone());
    if let Some(field) = first_differing_field(model, real) {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), field });
    }
  }
}

#[derive(Debug)]
enum Side {
  Model(ModelState),
  Real(ModelState, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(Self::Model)
  }
}

impl PartialEq for Side {
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    walks.borrow_mut().compare(model, real);
    true
  }
}

impl Eq for Side {}

#[derive(Default)]
struct RouterResizerStartDriver {
  system: Option<ActorSystem>,
  parent: Option<ActorRef>,
  name_taken: bool,
  last_spawn_result: String,
  last_reuse_result: String,
  walks: Rc<RefCell<Walks>>,
}

impl RouterResizerStartDriver {
  fn reset(&mut self) {
    let mut system = system_with_calling_thread("RouterResizerStart");
    let parent = system.actor_of_named(Props::new(|| ParentActor), "parent").unwrap();
    system.run_until_idle();
    self.system = Some(system);
    self.parent = Some(parent);
    self.name_taken = false;
    self.last_spawn_result = String::from("none");
    self.last_reuse_result = String::from("none");
    self.walks.borrow_mut().diverged = false;
  }

  fn send_command(&mut self, command: ParentCommand, rx: mpsc::Receiver<(bool, &'static str)>) -> (bool, &'static str) {
    let system = self.system.as_mut().expect("initialized");
    let parent = self.parent.as_ref().expect("initialized");
    parent.tell(command, parent.no_sender());
    system.run_until_idle();
    rx.recv().expect("parent replied")
  }
}

impl State<RouterResizerStartDriver> for Side {
  fn from_driver(driver: &RouterResizerStartDriver) -> Result<Self> {
    Ok(Self::Real(
      ModelState {
        name_taken: driver.name_taken,
        last_spawn_result: driver.last_spawn_result.clone(),
        last_reuse_result: driver.last_reuse_result.clone(),
      },
      Rc::clone(&driver.walks),
    ))
  }
}

impl ReplayDriver for RouterResizerStartDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    self.walks.borrow_mut().action = action.to_owned();
    match action {
      | "init" | "initBugNameStaysTaken" | "initBugReuseReportsNameTaken" => self.reset(),
      | "spawnThrowingHeldMessage" => {
        let (tx, rx) = mpsc::channel();
        let (name_taken, outcome) = self.send_command(ParentCommand::SpawnPool { fail_on_held: true, reply: tx }, rx);
        self.name_taken = name_taken;
        self.last_spawn_result = String::from(outcome);
      },
      | "spawnHealthyHeldMessage" => {
        let (tx, rx) = mpsc::channel();
        let (name_taken, outcome) = self.send_command(ParentCommand::SpawnPool { fail_on_held: false, reply: tx }, rx);
        self.name_taken = name_taken;
        self.last_spawn_result = String::from(outcome);
      },
      | "reuseSameName" => {
        let (tx, rx) = mpsc::channel();
        let (name_taken, outcome) = self.send_command(ParentCommand::ReuseName { reply: tx }, rx);
        self.name_taken = name_taken;
        self.last_reuse_result = String::from(outcome);
      },
      | "done" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RouterResizerStartDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(init: &str) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let driver = RouterResizerStartDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  walks.take()
}

#[test]
fn resizer_throw_at_held_message_frees_router_name_immediately_in_same_turn() {
  struct SameTurnParent(mpsc::Sender<(bool, bool)>);
  impl Actor for SameTurnParent {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
      if message.downcast_ref::<&str>() != Some(&"go") {
        return Ok(());
      }
      let head = HeadOfRoutee::default();
      let resizer = HeldMessageResizer { head: head.clone(), fail_on_held: true };
      let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
      let first = context.actor_of(head.routee().with_router(config), ROUTER_NAME);
      let got_config_err = matches!(first, Err(ActorCreationError::Configuration(_)));
      let second = context.actor_of(Props::empty(), ROUTER_NAME);
      let reuse_ok = second.is_ok();
      self.0.send((got_config_err, reuse_ok)).unwrap();
      Ok(())
    }
  }

  let (tx, rx) = mpsc::channel();
  let mut system = system_with_calling_thread("SameTurnReuse");
  let parent = system.actor_of_named(Props::new(move || SameTurnParent(tx.clone())), "parent").unwrap();
  parent.tell("go", parent.no_sender());
  system.run_until_idle();
  let (got_config_err, reuse_ok) = rx.recv().expect("parent reported result");
  assert!(got_config_err, "resizer throw at held message must return ConfigurationError");
  assert!(reuse_ok, "router name must be free immediately in the same parent turn");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_resizer_start_mbt() {
  let walks = replay("init");
  assert!(walks.found.is_empty(), "the system diverged from the model: {:#?}", walks.found.first());
  for action in ["spawnThrowingHeldMessage", "spawnHealthyHeldMessage", "reuseSameName"] {
    assert!(walks.compared.contains(action), "no walk reached `{action}`: {:?}", walks.compared);
  }
}

const MUTANTS: [(&str, (&str, &str)); 2] = [
  ("initBugNameStaysTaken", ("spawnThrowingHeldMessage", "nameTaken")),
  ("initBugReuseReportsNameTaken", ("reuseSameName", "lastReuseResult")),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_resizer_start_mbt_rejects_each_mutant() {
  for (init, expected) in MUTANTS {
    let found = replay(init).found;
    assert!(!found.is_empty(), "{init}: mutant was not rejected");
    for divergence in &found {
      assert_eq!(
        (divergence.action.as_str(), divergence.field),
        expected,
        "{init}: expected divergence at {expected:?}, got ({}, {})",
        divergence.action,
        divergence.field
      );
    }
  }
}
