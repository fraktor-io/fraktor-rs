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

mod support {
  mod replay_trail;
  mod resizable_pool_failed_routing_mbt_test;

  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use core::result;
use std::{
  cell::RefCell,
  collections::{BTreeSet, VecDeque},
  env, io,
  num::NonZeroUsize,
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, error::ActorCreationError, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
  },
  message::Message,
  routing::{
    management::{GetRoutees, Routees},
    router_config::{PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::{test_actor_ref::CALLING_THREAD_DISPATCHER_ID, test_kit_extension::TestTimeFactor};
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
const ROUTEES: usize = 2;
const ROUTER_NAME: &str = "resizer-pool";

/// What the last creation of a pool gave.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Spawn {
  #[default]
  NotSpawned,
  Created,
  ConfigurationFailed,
  /// Any other refusal, which the model never has.
  FailedOtherwise,
}

/// What the creation of a plain actor under the name of the pool gave.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Reuse {
  #[default]
  NotReused,
  Reused,
  NameTaken,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  name_taken: bool,
  spawn: Spawn,
  reuse: Reuse,
  routees: usize,
  refused: usize,
  left_routees: usize,
}

#[derive(Deserialize)]
struct Seen {
  state: ModelState,
}

#[derive(Clone, Copy, Debug)]
enum Command {
  SpawnThrowingInitialResize,
  SpawnThrowingHeldMessage,
  SpawnHealthyHeldMessage,
  ReuseName,
}

/// What a parent has done in its one turn.
#[derive(Default)]
struct TurnReport {
  seen: ModelState,
  pool: Option<(ActorRef, Crew)>,
  refused: Vec<Crew>,
}

/// Takes all commands of a walk in one turn, so that no routee runs between them.
struct ParentActor(mpsc::Sender<TurnReport>);

impl ParentActor {
  fn spawn_pool(context: &mut ActorContext<'_>, command: Command, report: &mut TurnReport) {
    let (crew, head) = (Crew::default(), HeadOfRoutee::default());
    let config = RouterConfig::new(PoolKind::RoundRobin, ROUTEES);
    let config = match command {
      | Command::SpawnThrowingInitialResize => config.with_resizer(FailsInitialResize),
      | _ => {
        let fail_on_held = matches!(command, Command::SpawnThrowingHeldMessage);
        config.with_resizer(HeldMessageResizer { head: head.clone(), fail_on_held })
      },
    };
    let routee = crew.routee(&head).with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
    report.seen.spawn = match context.actor_of(routee.with_router(config), ROUTER_NAME) {
      | Ok(pool) => {
        report.pool = Some((pool, crew));
        Spawn::Created
      },
      | Err(ActorCreationError::Configuration(_)) => {
        report.refused.push(crew);
        Spawn::ConfigurationFailed
      },
      | Err(_) => Spawn::FailedOtherwise,
    };
  }
}

impl Actor for ParentActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Some(turn) = message.downcast_ref::<Vec<Command>>() else {
      return Ok(());
    };
    let mut report = TurnReport::default();
    for command in turn {
      match command {
        | Command::ReuseName => {
          report.seen.reuse = match context.actor_of(Props::empty(), ROUTER_NAME) {
            | Ok(_) => Reuse::Reused,
            | Err(ActorCreationError::InvalidName(_)) => Reuse::NameTaken,
            | Err(other) => panic!("unexpected reuse error: {other:?}"),
          };
        },
        | command => Self::spawn_pool(context, *command, &mut report),
      }
    }
    report.seen.name_taken = context.child(ROUTER_NAME).is_some();
    report.seen.refused = report.refused.len();
    self.0.send(report).unwrap();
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
  [
    ("nameTaken", expected.name_taken != actual.name_taken),
    ("spawn", expected.spawn != actual.spawn),
    ("reuse", expected.reuse != actual.reuse),
    ("routees", expected.routees != actual.routees),
    ("refused", expected.refused != actual.refused),
    ("leftRoutees", expected.left_routees != actual.left_routees),
  ]
  .into_iter()
  .find_map(|(field, differs)| differs.then_some(field))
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
    Seen::deserialize(deserializer).map(|seen| Self::Model(seen.state))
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

/// Plays the walk so far in one turn of a new parent for every step.
#[derive(Default)]
struct RouterResizerStartDriver {
  turn: Vec<Command>,
  seen: ModelState,
  walks: Rc<RefCell<Walks>>,
}

impl RouterResizerStartDriver {
  fn play(&mut self) {
    let (reports, report) = mpsc::channel();
    let mut system = system_with_calling_thread("RouterResizerStart");
    let parent = system.actor_of_named(Props::new(move || ParentActor(reports.clone())), "parent").unwrap();
    parent.tell(self.turn.clone(), parent.no_sender());
    system.run_until_idle();
    let TurnReport { mut seen, pool, refused } = report.try_recv().expect("the turn of the parent is over");

    let left: Vec<_> = refused.iter().flat_map(|crew| crew.made.lock().unwrap().clone()).collect();
    for crew in pool.iter().map(|(_, crew)| crew).chain(&refused) {
      crew.took.lock().unwrap().clear();
    }
    if let Some((pool, _)) = &pool {
      for _ in 0..ROUTEES {
        pool.tell("work", pool.no_sender());
      }
    }
    for routee in &left {
      routee.tell("still there", routee.no_sender());
    }
    system.run_until_idle();
    seen.routees = pool.map_or(0, |(_, crew)| crew.answering());
    seen.left_routees = refused.iter().map(Crew::answering).sum();
    self.seen = seen;
  }
}

impl State<RouterResizerStartDriver> for Side {
  fn from_driver(driver: &RouterResizerStartDriver) -> Result<Self> {
    Ok(Self::Real(driver.seen, Rc::clone(&driver.walks)))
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
    let command = match action {
      | "init" => {
        self.walks.borrow_mut().diverged = false;
        self.turn.clear();
        self.seen = ModelState::default();
        return Ok(());
      },
      | "done" => return Ok(()),
      | "spawnThrowingInitialResize" => Command::SpawnThrowingInitialResize,
      | "spawnThrowingHeldMessage" | "mutantNameStaysTaken" => Command::SpawnThrowingHeldMessage,
      | "spawnHealthyHeldMessage" | "mutantLeftRouteesKeepTheirNames" => Command::SpawnHealthyHeldMessage,
      | "reuseSameName" | "mutantReuseReportsNameTaken" => Command::ReuseName,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    self.turn.push(command);
    self.play();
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

/// Plays the walks of the model that take `step`.
fn replay(step: &str) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let driver = RouterResizerStartDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: format!("router_resizer_start {step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some("router_resizer_start_contract".to_owned()),
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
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
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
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

/// Where the start of the first pool fails, after it has made at least one routee.
#[derive(Clone, Copy, Debug)]
enum FailsAt {
  InitialResize,
  HeldMessage,
  LaterRoutee,
  Head,
}

/// The dispatcher of the parent and of the pools, which runs only when the test says so.
const DRIVEN: &str = "driven-dispatcher";
/// The dispatcher that refuses its tasks, or all but the first one.
const REFUSING: &str = "refusing-dispatcher";

/// Keeps its tasks for the test to run, so that nothing runs beside the turn of the parent.
#[derive(Clone)]
struct HandDriven {
  tasks: Arc<Mutex<VecDeque<Runnable>>>,
  /// How many more tasks it takes.
  accepts: Arc<AtomicUsize>,
}

impl DispatcherExecutor for HandDriven {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    if self.accepts.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_err() {
      return Err(RejectedExecution::new(task).into());
    }
    self.tasks.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for HandDriven {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

impl HandDriven {
  /// Runs the tasks until `done`, which other threads may bring about.
  #[track_caller]
  fn run_until(&self, done: impl Fn() -> bool) {
    let factor = TestTimeFactor::from_env();
    let start = Instant::now();
    loop {
      while let Some(task) = self.next() {
        task.run();
      }
      if done() {
        return;
      }
      assert!(start.elapsed() < factor.dilated(Duration::from_secs(10)), "the system gets there in time");
      thread::sleep(factor.dilated(Duration::from_millis(1)));
    }
  }

  fn next(&self) -> Option<Runnable> {
    self.tasks.lock().unwrap().pop_front()
  }
}

struct FailsInitialResize;

impl Resizer for FailsInitialResize {
  fn is_time_for_resize(&self, _message_counter: u64) -> result::Result<bool, ActorError> {
    Ok(true)
  }

  fn resize(&self, _current_routees: &[Routee]) -> result::Result<i32, ActorError> {
    Err(ActorError::message("resizer failed on initial resize"))
  }
}

/// The routees of one pool, and which of them took each message.
#[derive(Clone, Default)]
struct Crew {
  made: Arc<Mutex<Vec<ActorRef>>>,
  took: Arc<Mutex<Vec<ActorRef>>>,
}

impl Crew {
  fn routee(&self, head: &HeadOfRoutee) -> Props {
    let (crew, head) = (self.clone(), head.clone());
    Props::with_context(move |context| {
      *head.0.lock().unwrap() = Some(context.parent());
      crew.made.lock().unwrap().push(context.self_ref());
      CrewMember(crew.clone())
    })
  }

  /// How many of the routees have taken a message.
  fn answering(&self) -> usize {
    let took = self.took.lock().unwrap();
    self.made.lock().unwrap().iter().filter(|routee| took.contains(routee)).count()
  }
}

fn by_name(mut routees: Vec<ActorRef>) -> Vec<ActorRef> {
  routees.sort_by_key(|routee| routee.path().name().to_string());
  routees
}

struct CrewMember(Crew);

impl Actor for CrewMember {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.0.took.lock().unwrap().push(context.self_ref());
    Ok(())
  }
}

/// Retries a pool that fails at `fails_at`, under the same name and in the same turn.
struct RetryingParent {
  fails_at: FailsAt,
  failed: Crew,
  retried: Crew,
  pool: mpsc::Sender<ActorRef>,
}

impl Actor for RetryingParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    let head = HeadOfRoutee::default();
    let routee = self.failed.routee(&head);
    let two = RouterConfig::new(PoolKind::RoundRobin, 2).with_router_dispatcher(DRIVEN);
    let failing = match self.fails_at {
      | FailsAt::InitialResize => {
        routee.with_dispatcher(DRIVEN).with_router(two.clone().with_resizer(FailsInitialResize))
      },
      | FailsAt::HeldMessage => routee
        .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
        .with_router(two.clone().with_resizer(HeldMessageResizer { head, fail_on_held: true })),
      | FailsAt::LaterRoutee => routee.with_dispatcher(REFUSING).with_router(two.clone()),
      | FailsAt::Head => routee.with_dispatcher(DRIVEN).with_router(two.clone().with_router_dispatcher(REFUSING)),
    };
    let first = context.actor_of(failing, ROUTER_NAME);
    assert!(matches!(first, Err(ActorCreationError::Configuration(_))), "{:?}: {first:?}", self.fails_at);
    let next = self.retried.routee(&HeadOfRoutee::default()).with_dispatcher(DRIVEN).with_router(two);
    let second = context.actor_of(next, ROUTER_NAME);
    self.pool.send(second.expect("the name of the pool is free again")).unwrap();
    Ok(())
  }
}

/// Ends its system also when an assertion fails. `terminate` waits for actors that only the
/// thread of the test runs.
struct DrivenSystem {
  system: ActorSystem,
  runs: HandDriven,
}

impl Drop for DrivenSystem {
  fn drop(&mut self) {
    let (system, runs) = (&self.system, &self.runs);
    thread::scope(|scope| {
      scope.spawn(|| system.terminate());
      runs.run_until(|| system.when_terminated().is_completed());
    });
  }
}

/// A new cell has children of its own, so the routees of the failed pool, which go on, take no
/// name away from those of the next pool (`dungeon/Children.scala:316-337`,
/// `RoutedActorCell.scala:114-130`, #2836).
fn a_retried_pool_has_all_its_routees(fails_at: FailsAt) {
  let accepted = usize::from(matches!(fails_at, FailsAt::LaterRoutee));
  let runs = HandDriven { tasks: Arc::default(), accepts: Arc::new(AtomicUsize::new(usize::MAX)) };
  let refusing = HandDriven { tasks: Arc::clone(&runs.tasks), accepts: Arc::new(AtomicUsize::new(accepted)) };
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(calling_thread)
    .with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
      Throughput::new(5),
    )
    .with_executor(DRIVEN, Arc::new(runs.clone()), Throughput::new(5))
    .with_executor(REFUSING, Arc::new(refusing), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(dispatchers)
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)));
  let system = ActorSystem::with_setup("SameTurnRetry", Arc::new(ChannelBoundary::new()), setup);
  let mut driven = DrivenSystem { system, runs: runs.clone() };
  let (failed, retried) = (Crew::default(), Crew::default());
  let (sends_pool, second) = mpsc::channel();
  let parent = Props::new({
    let (failed, retried) = (failed.clone(), retried.clone());
    move || RetryingParent { fails_at, failed: failed.clone(), retried: retried.clone(), pool: sends_pool.clone() }
  });
  let parent = driven.system.actor_of(parent.with_dispatcher(DRIVEN));
  parent.tell("go", parent.no_sender());
  let made = RefCell::new(None);
  runs.run_until(|| {
    *made.borrow_mut() = second.try_recv().ok();
    made.borrow().is_some()
  });
  let pool = made.take().expect("the parent has made the second pool");

  let ask = pool.ask(GetRoutees);
  runs.run_until(|| ask.is_completed());
  let answer = ask.try_await_result(Duration::ZERO).expect("the head of the second pool answers");
  let held = answer.downcast_ref::<Routees>().expect("the routees of the second pool").routees().to_vec();
  let routees = by_name(retried.made.lock().unwrap().clone());
  let paths: Vec<_> = routees.iter().map(|routee| routee.path().to_string()).collect();
  assert_eq!(paths, ["$a", "$b"].map(|name| format!("{}/{name}", pool.path())), "{fails_at:?}: second pool");
  assert_eq!(held, routees.iter().cloned().map(Routee::ActorRef).collect::<Vec<_>>(), "{fails_at:?}");
  for _ in 0..2 {
    pool.tell("work", pool.no_sender());
  }
  runs.run_until(|| retried.took.lock().unwrap().len() == 2);
  assert_eq!(by_name(retried.took.lock().unwrap().clone()), routees, "{fails_at:?}: each routee has its turn");

  // The dispatcher that refused the second routee refuses the first one from then on, too.
  let left = failed.made.lock().unwrap().clone();
  assert_eq!(left.len(), 2 - accepted, "{fails_at:?}: the routees of the failed pool");
  if accepted == 0 {
    for routee in &left {
      routee.tell("still there", routee.no_sender());
    }
    runs.run_until(|| failed.took.lock().unwrap().len() >= 2);
    let took = by_name(failed.took.lock().unwrap().clone());
    assert_eq!(took, by_name(left), "{fails_at:?}: the routees of the failed pool go on, without the new work");
  }
}

#[test]
fn a_pool_retried_in_the_turn_of_a_failed_initial_resize_has_all_its_routees() {
  a_retried_pool_has_all_its_routees(FailsAt::InitialResize);
}

#[test]
fn a_pool_retried_in_the_turn_of_a_failed_held_message_has_all_its_routees() {
  a_retried_pool_has_all_its_routees(FailsAt::HeldMessage);
}

#[test]
fn a_pool_retried_in_the_turn_of_a_refused_later_routee_has_all_its_routees() {
  a_retried_pool_has_all_its_routees(FailsAt::LaterRoutee);
}

#[test]
fn a_pool_retried_in_the_turn_of_a_refused_head_has_all_its_routees() {
  a_retried_pool_has_all_its_routees(FailsAt::Head);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_resizer_start_mbt() {
  let walks = replay("step");
  assert!(walks.found.is_empty(), "the system diverged from the model: {:#?}", walks.found.first());
  for action in ["spawnThrowingInitialResize", "spawnThrowingHeldMessage", "spawnHealthyHeldMessage", "reuseSameName"] {
    assert!(walks.compared.contains(action), "no walk reached `{action}`: {:?}", walks.compared);
  }
}

/// The walks with a mutant, the action that breaks the rule, and the field that shows it.
const MUTANTS: [(&str, (&str, &str)); 3] = [
  ("mutantStepNameStaysTaken", ("mutantNameStaysTaken", "nameTaken")),
  ("mutantStepReuseReportsNameTaken", ("mutantReuseReportsNameTaken", "reuse")),
  ("mutantStepLeftRouteesKeepTheirNames", ("mutantLeftRouteesKeepTheirNames", "routees")),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_resizer_start_mbt_rejects_each_mutant() {
  for (step, expected) in MUTANTS {
    let found = replay(step).found;
    assert!(!found.is_empty(), "{step}: mutant was not rejected");
    for divergence in &found {
      assert_eq!(
        (divergence.action.as_str(), divergence.field),
        expected,
        "{step}: expected divergence at {expected:?}, got ({}, {})",
        divergence.action,
        divergence.field
      );
    }
  }
}
