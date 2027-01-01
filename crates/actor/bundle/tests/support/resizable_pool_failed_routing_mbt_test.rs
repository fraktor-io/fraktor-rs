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

//! Replays crates/actor/kernel/specs/interface/resizable_pool_failed_routing_contract.qnt (#3673) on a consistent
//! hashing pool whose hash mapping panics for some messages. A parent creates the pool with `context.actor_of`, and
//! the initial resize sends the pool what it holds until its start is over.

use std::{
  cell::RefCell,
  mem,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::ActorCreationError,
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
  routing::{
    consistent_hashing::{ConsistentHashKey, ConsistentHashMapping},
    management::{GetRoutees, Routees},
    router_config::{PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_testkit::{test_actor_ref::CALLING_THREAD_DISPATCHER_ID, test_kit_extension::TestTimeFactor};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use super::{differences_after, Compared, Differences, Fields, Trail};
use crate::{system_with_calling_thread, HeadOfRoutee};

const SPEC: &str = "../kernel/specs/interface/resizable_pool_failed_routing_contract.qnt";
const MODEL: &str = "resizable_pool_failed_routing_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (60, 9);
const MOST_ROUTEES: usize = 4;
const UNROUTABLE: &str = "the hash mapping panics (expected)";
const NO_ANSWER: &str = "the resizer panics (expected)";
const DROPPED: &str = "the drop of the message panics (expected)";

/// Whether the hash mapping of the pool has a key for a message, or panics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
  Routable,
  Unroutable,
}

/// A message whose drop panics, if it is not routable.
struct Fragile(Kind);

impl Drop for Fragile {
  fn drop(&mut self) {
    if self.0 == Kind::Unroutable {
      resume_unwind(Box::new(DROPPED));
    }
  }
}

fn key_of(message: &Message) -> Option<ConsistentHashKey> {
  let kind = message.downcast_ref::<Kind>().copied().or_else(|| message.downcast_ref::<Fragile>().map(|held| held.0));
  match kind? {
    | Kind::Routable => Some("key".into()),
    | Kind::Unroutable => resume_unwind(Box::new(UNROUTABLE)),
  }
}

/// The resizer of the spec. Its initial resize sends the pool what the pool holds.
struct EverySecondMessage {
  head: HeadOfRoutee,
  held: Mutex<Vec<Message>>,
  /// Whether the initial resize is still to come.
  is_new: AtomicBool,
  /// Whether it panics for the first message.
  panics: bool,
}

impl Resizer for EverySecondMessage {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    if self.panics && message_counter == 1 {
      resume_unwind(Box::new(NO_ANSWER));
    }
    Ok(message_counter == 0 || message_counter % 2 == 1)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let held = mem::take(&mut *self.held.lock().unwrap());
    for message in held {
      let head = self.head.0.lock().unwrap().clone().expect("the first routee has run");
      head.tell(message, head.no_sender());
    }
    let is_initial = self.is_new.swap(false, Ordering::SeqCst);
    Ok(i32::from(!is_initial && current_routees.len() < MOST_ROUTEES))
  }
}

/// A routee that runs as soon as it is created, tells who its parent is, and counts its messages.
struct Counting(Arc<AtomicUsize>);

impl Actor for Counting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// The pool under test, and what it has to work with.
#[derive(Clone, Default)]
struct Recipe {
  head: HeadOfRoutee,
  delivered: Arc<AtomicUsize>,
}

impl Recipe {
  fn pool(&self, held: Vec<Message>, panics: bool) -> Props {
    let (head, delivered) = (self.head.clone(), Arc::clone(&self.delivered));
    let routee = Props::with_context(move |context| {
      *head.0.lock().unwrap() = Some(context.parent());
      Counting(Arc::clone(&delivered))
    });
    let resizer =
      EverySecondMessage { head: self.head.clone(), held: Mutex::new(held), is_new: AtomicBool::new(true), panics };
    let pool = RouterConfig::new(PoolKind::ConsistentHashing { virtual_nodes_factor: 10 }, 1)
      .with_hash_mapping(ConsistentHashMapping::new(key_of))
      .with_resizer(resizer);
    routee.with_dispatcher(CALLING_THREAD_DISPATCHER_ID).with_router(pool)
  }
}

type Created = Result<ActorRef, ActorCreationError>;

/// Creates the pool that it is sent, and keeps its children when it is restarted.
struct Parent(mpsc::Sender<Created>);

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(pool) = message.downcast_ref::<Props>() {
      self.0.send(context.actor_of(pool.clone(), "pool")).unwrap();
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A pool that has started in a system of its own.
struct Running {
  system: ActorSystem,
  pool: ActorRef,
  recipe: Recipe,
  start: Start,
}

impl Running {
  fn system() -> (ActorSystem, ActorRef, mpsc::Receiver<Created>) {
    let mut system = system_with_calling_thread("FailedRouting");
    let (created, outcome) = mpsc::channel();
    let parent = system.actor_of_named(Props::new(move || Parent(created.clone())), "parent").unwrap();
    system.run_until_idle();
    (system, parent, outcome)
  }

  /// Starts a pool that holds `held` by the end of its start.
  fn start(held: Vec<Message>, panics: bool) -> Self {
    let (mut system, parent, outcome) = Self::system();
    let recipe = Recipe::default();
    parent.tell(recipe.pool(held, panics), parent.no_sender());
    system.run_until_idle();
    let start = match outcome.try_recv().expect("the parent has asked for the pool") {
      | Ok(_) => Start::Created,
      | Err(ActorCreationError::Configuration(_)) => Start::ConfigurationFailed,
      | Err(other) => panic!("an unexpected refusal: {other:?}"),
    };
    let pool = recipe.head.0.lock().unwrap().clone().expect("the first routee has run");
    Self { system, pool, recipe, start }
  }

  /// Sends `message`, and returns the panic that came back to the sender.
  fn send(&mut self, message: Message) -> Option<&'static str> {
    let thrown = catch_unwind(AssertUnwindSafe(|| self.pool.tell(message, self.pool.no_sender()))).err();
    self.system.run_until_idle();
    thrown.map(|payload| *payload.downcast::<&'static str>().expect("a panic of this test"))
  }

  /// Hands `message` to the head, as `TestActorRef.receive` does.
  fn hand_head(&mut self, message: Message) -> RunOutcome {
    let outcome = self.system.downgrade().receive_directly(&self.pool, message, self.pool.no_sender());
    self.system.run_until_idle();
    outcome
  }

  fn routees(&mut self) -> usize {
    let answer = self.pool.ask(GetRoutees);
    self.system.run_until_idle();
    let answer = answer.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
    answer.expect("the head answers").downcast_ref::<Routees>().expect("the answer is Routees").routees().len()
  }

  fn delivered(&self) -> usize {
    self.recipe.delivered.load(Ordering::SeqCst)
  }
}

/// What `actor_of` gave.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Start {
  #[default]
  NotStarted,
  Created,
  ConfigurationFailed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize)]
struct Observed {
  start: Start,
  routees: usize,
  delivered: usize,
  thrown: usize,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("start", format!("{:?}", self.start)),
      ("routees", self.routees.to_string()),
      ("delivered", self.delivered.to_string()),
      ("thrown", self.thrown.to_string()),
    ]
  }
}

#[derive(Default)]
struct Pool {
  held: Vec<Kind>,
  running: Option<Running>,
  observed: Observed,
  trail: Rc<RefCell<Trail>>,
}

impl Pool {
  fn running(&mut self) -> &mut Running {
    self.running.as_mut().expect("the pool has started")
  }

  fn send(&mut self, kind: Kind) {
    let thrown = self.running().send(Message::new(kind));
    assert!(thrown.is_none_or(|text| text == UNROUTABLE), "{thrown:?}");
    self.observed.thrown += usize::from(thrown.is_some());
  }
}

impl ReplayDriver for Pool {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => {
        (self.held, self.running, self.observed) = Default::default();
        return Ok(());
      },
      | "holdRoutable" => self.held.push(Kind::Routable),
      | "holdUnroutable" => self.held.push(Kind::Unroutable),
      | "startPool" | "mutantStartLosesTheResize" => {
        let held = self.held.drain(..).map(Message::new).collect();
        self.running = Some(Running::start(held, false));
      },
      | "sendRoutable" => self.send(Kind::Routable),
      | "sendUnroutable" | "mutantSendLosesTheResize" => self.send(Kind::Unroutable),
      | "handHeadRoutable" | "mutantHeadRoutes" => drop(self.running().hand_head(Message::new(Kind::Routable))),
      | "handHeadUnroutable" => drop(self.running().hand_head(Message::new(Kind::Unroutable))),
      | "rest" => {},
      | other => panic!("the replay has no action {other}"),
    }
    if let Some(running) = &mut self.running {
      let (start, routees, delivered) = (running.start, running.routees(), running.delivered());
      self.observed = Observed { start, routees, delivered, ..self.observed };
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    Ok(Compared::observed(self.observed, &self.trail))
  }
}

impl State<Pool> for Compared<Observed> {
  fn from_driver(driver: &Pool) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Pool {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`, and returns where the pool leaves the model.
fn replay(step: &str, mode: ReplayMode) -> Differences {
  let driver = Pool::default();
  let trail = Rc::clone(&driver.trail);
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x3673".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
  differences
}

fn assert_matches_the_model(mode: ReplayMode) {
  assert_eq!(replay("step", mode), Differences::new(), "the pool leaves the model");
}

/// Each broken model parts from the pool at its own step alone, and in one field alone.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let lost_at_start = differences_after("mutantStartLosesTheResize", &[("routees", "1", "2")]);
  assert_eq!(replay("mutantStepStartLosesTheResize", mode), lost_at_start);
  for (walk, mutant, field) in [
    ("mutantStepSendLosesTheResize", "mutantSendLosesTheResize", "routees"),
    ("mutantStepHeadRoutes", "mutantHeadRoutes", "delivered"),
  ] {
    let differences = replay(walk, mode);
    assert!(!differences.is_empty(), "{walk}: no walk parts from the pool");
    for (action, fields) in &differences {
      let fields: Vec<_> = fields.iter().map(|(field, ..)| *field).collect();
      assert_eq!((action.as_str(), fields.as_slice()), (mutant, [field].as_slice()), "{walk}");
    }
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn resizable_pool_failed_routing_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn resizable_pool_failed_routing_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn resizable_pool_failed_routing_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn resizable_pool_failed_routing_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}

/// `Resize` goes to the head ahead of the message that the routing logic throws for
/// (`Resizer.scala:302-309`), so the pool resizes after the start that the throw breaks off
/// (`RepointableActorRef.scala:224-250`), and again when the next one is due.
#[test]
fn a_held_message_that_cannot_be_routed_leaves_the_resize_to_the_pool() {
  let mut running = Running::start(vec![Message::new(Kind::Unroutable)], false);
  assert_eq!(running.start, Start::ConfigurationFailed);
  assert_eq!(running.routees(), 2, "the resize of the message that failed");
  assert_eq!(running.send(Message::new(Kind::Routable)), None);
  assert_eq!(running.send(Message::new(Kind::Routable)), None);
  assert_eq!((running.routees(), running.delivered()), (3, 2), "the next resize is not held back");
}

/// The parent of an attached pool starts it in a turn of its own, and fails with what the routing
/// logic throws (`RepointableActorRef.scala:112-135`). The pool resizes all the same.
#[test]
fn an_attached_pool_that_cannot_route_a_held_message_resizes() {
  let (mut system, parent, _outcome) = Running::system();
  let recipe = Recipe::default();
  let strategy = SupervisorStrategy::default_strategy();
  let pool = system.downgrade().try_spawn_child(&parent, recipe.pool(Vec::new(), false), None, strategy).unwrap();
  pool.tell(Kind::Unroutable, pool.no_sender());
  system.run_until_idle();

  let mut running = Running { system, pool, recipe, start: Start::Created };
  assert_eq!(running.routees(), 2, "the resize of the message that failed");
  assert_eq!(running.send(Message::new(Kind::Routable)), None);
  assert_eq!(running.send(Message::new(Kind::Routable)), None);
  assert_eq!((running.routees(), running.delivered()), (3, 2), "the next resize is not held back");
}

/// `RouterActor.receive` has no case for a message that is not one of the management of the router
/// (`RoutedActorCell.scala:168-181`), so the head neither routes it nor counts it for the resizer.
#[test]
fn a_head_that_is_handed_an_unroutable_message_still_resizes() {
  let mut running = Running::start(Vec::new(), false);
  let outcome = running.hand_head(Message::new(Kind::Unroutable));
  assert_eq!(running.send(Message::new(Kind::Routable)), None);
  assert_eq!(running.routees(), 2, "the head resizes for the first message it routes");
  assert!(matches!(outcome, RunOutcome::Completed), "the message is unhandled");
}

/// The message goes while the panic of the hash mapping or of the resizer unwinds. Its own panic stays
/// inside then, and the process goes on.
#[test]
fn a_message_that_panics_in_its_drop_does_not_abort_a_failed_send() {
  for (panics, thrown) in [(false, UNROUTABLE), (true, NO_ANSWER)] {
    let mut running = Running::start(Vec::new(), panics);
    assert_eq!(running.send(Message::new(Fragile(Kind::Unroutable))), Some(thrown));
    assert_eq!(running.send(Message::new(Kind::Routable)), None);
    assert_eq!(running.delivered(), 1, "{thrown}: the pool goes on");

    let held = [Fragile(Kind::Unroutable), Fragile(Kind::Unroutable)].map(Message::new).into();
    let mut running = Running::start(held, panics);
    assert_eq!(running.start, Start::ConfigurationFailed, "{thrown}");
    assert_eq!(running.send(Message::new(Kind::Routable)), None);
    assert_eq!(running.delivered(), 1, "{thrown}: the pool goes on");
  }
}
