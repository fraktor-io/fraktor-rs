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

//! Replays `run_failure_types_contract.qnt` on real actors (#3040): a call of the kernel that is
//! refused inside a run reaches the decider with its type, on a boundary without a failure catcher.
//!
//! Each `startAndFail` starts a system of its own. The negative controls go both ways: two broken
//! models that the actors have to leave, and two broken children, whose failure is a panic or a bare
//! text, that have to leave the model.

mod support {
  mod no_catcher_boundary;
  mod replay_trail;
  pub(super) use no_catcher_boundary::NoCatcherBoundary;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fmt::Display;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection};
use fraktor_actor_kernel::kernel::actor::error::{
  ActorCreationError, ForeignFunctionRefError, UnregisteredStateError, WatchMessageMismatchError,
};
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState, FSM_TIMER_MAX_DELAY};
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, FailureKind, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, FunctionRef, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::backoff::{BackoffOpts, BackoffSupervisor};
use fraktor_actor_kernel::kernel::routing::management::AdjustPoolSize;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, NoCatcherBoundary, Trail};

const SPEC: &str = "../kernel/specs/interface/run_failure_types_contract.qnt";
const MODEL: &str = "run_failure_types_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (30, 6);
/// The name that no actor can have, for the child of the backoff supervisor.
const REFUSED_NAME: &str = "not/a/name";
/// The dispatcher that no system has, for the routee of the pool.
const ABSENT_DISPATCHER: &str = "absent";

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag", content = "value")]
enum Failure {
  WatchConflict,
  ForeignFunctionRef,
  UnregisteredState,
  RefusedTimeout,
  RefusedChild,
  RefusedRoutee,
}

impl Failure {
  const ALL: [Self; 6] = [
    Self::WatchConflict,
    Self::ForeignFunctionRef,
    Self::UnregisteredState,
    Self::RefusedTimeout,
    Self::RefusedChild,
    Self::RefusedRoutee,
  ];

  /// Reads the type of `cause`. An `ActorCreationError` also has to name what was refused.
  fn of(cause: &FailureCause) -> Option<Self> {
    let names = |text: &str| cause.message().is_some_and(|message| message.contains(text));
    if cause.is::<WatchMessageMismatchError>() {
      Some(Self::WatchConflict)
    } else if cause.is::<ForeignFunctionRefError>() {
      Some(Self::ForeignFunctionRef)
    } else if cause.is::<UnregisteredStateError>() {
      Some(Self::UnregisteredState)
    } else if cause.is::<ScheduleError>() {
      Some(Self::RefusedTimeout)
    } else if cause.is::<ActorCreationError>() && names(REFUSED_NAME) {
      Some(Self::RefusedChild)
    } else if cause.is::<ActorCreationError>() && names(ABSENT_DISPATCHER) {
      Some(Self::RefusedRoutee)
    } else {
      None
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Cause {
  #[serde(rename = "NoCause")]
  Nothing,
  TextOnly,
  Typed(Failure),
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Child {
  NotStarted,
  Running,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Observed {
  cause: Cause,
  decisions: usize,
  child: Child,
  unwound: bool,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("cause", format!("{:?}", self.cause)),
      ("decisions", self.decisions.to_string()),
      ("child", format!("{:?}", self.child)),
      ("unwound", self.unwound.to_string()),
    ]
  }
}

/// How a child passes on the refusal of a call that it made itself.
#[derive(Clone, Copy, Debug)]
enum Propagation {
  /// With `?`, as an actor has to.
  Typed,
  /// As the calls did before #3040.
  Panic,
  /// As the text of the refusal alone.
  Text,
}

impl Propagation {
  fn pass_on<T, E: Display + Into<ActorError>>(self, result: Result<T, E>) -> Result<(), ActorError> {
    match (result, self) {
      | (Ok(_), _) => Ok(()),
      | (Err(refusal), Self::Typed) => Err(refusal.into()),
      | (Err(refusal), Self::Panic) => panic!("{refusal}"),
      | (Err(refusal), Self::Text) => Err(ActorError::message(refusal.to_string())),
    }
  }
}

/// The message on which a child fails.
#[derive(Clone, Copy)]
struct Fail;

/// Watches `target` with a message, and then without one.
struct Watcher {
  target: ActorRef,
  propagation: Propagation,
}

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      context.watch_with(&self.target, "ended")?;
      return self.propagation.pass_on(context.watch(&self.target));
    }
    Ok(())
  }
}

/// Removes the function reference that another actor put into the slot.
struct Remover {
  foreign: Arc<Mutex<Option<FunctionRef>>>,
  propagation: Propagation,
}

impl Actor for Remover {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      let foreign = self.foreign.lock().expect("the slot").take().expect("the owner made its reference");
      let result = context.remove_function_ref(&foreign);
      *self.foreign.lock().expect("the slot") = Some(foreign);
      return self.propagation.pass_on(result);
    }
    Ok(())
  }
}

/// Makes a function reference of its own.
struct Owner(Arc<Mutex<Option<FunctionRef>>>);

impl Actor for Owner {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.0.lock().expect("the slot") = Some(context.add_function_ref(|_, _| {}));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Returns the child that fails with `failure`. `foreign` is the slot of the [`Owner`].
fn failing_child(failure: Failure, propagation: Propagation, foreign: &Arc<Mutex<Option<FunctionRef>>>) -> Props {
  match failure {
    | Failure::WatchConflict => {
      Props::with_context(move |context| Watcher { target: context.actor_of_anonymous(Props::empty()), propagation })
    },
    | Failure::ForeignFunctionRef => {
      let foreign = Arc::clone(foreign);
      Props::new(move || Remover { foreign: Arc::clone(&foreign), propagation })
    },
    | Failure::UnregisteredState => Props::with_context(|context| {
      let mut fsm = Fsm::new(context);
      fsm.with_state_display();
      fsm.start_with(9_u8, ());
      fsm.when(1, |_, _, _, _| Ok(None));
      fsm
    }),
    | Failure::RefusedTimeout => Props::with_context(|context| {
      let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
      let mut fsm = Fsm::new(context);
      fsm.start_with(1_u8, ());
      fsm.when(1, |_, _, _, _| Ok(Some(FsmState::goto(2))));
      fsm.when_with_state_timeout(2, Some(over), |_, _, _, _| Ok(Some(FsmState::stay())));
      fsm
    }),
    | Failure::RefusedChild => {
      let second = Duration::from_secs(1);
      BackoffSupervisor::props(BackoffOpts::on_stop(Props::empty(), REFUSED_NAME, second, second, 0.0)).unwrap()
    },
    | Failure::RefusedRoutee => Props::empty().with_router(RouterConfig::new(PoolKind::RoundRobin, 0)),
  }
}

type Decisions = Arc<Mutex<Vec<Cause>>>;

/// Resumes a child whose failure has a known type, and stops any other one.
struct Parent {
  child: Props,
  slot: Arc<Mutex<Option<ActorRef>>>,
  decisions: Decisions,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.slot.lock().expect("the slot") = Some(context.actor_of(self.child.clone(), "child")?);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let decisions = Arc::clone(&self.decisions);
    SupervisorStrategy::one_for_one(3).with_decider(move |_, cause| {
      let in_creation = cause.kind() == FailureKind::Initialization;
      // The failure of a creation has the failure of the hook below it.
      let failure = Failure::of(if in_creation { cause.cause().unwrap_or(cause) } else { cause });
      decisions.lock().expect("the decisions").push(failure.map_or(Cause::TextOnly, Cause::Typed));
      if in_creation || failure.is_none() {
        Directive::Stop
      } else {
        Directive::Resume
      }
    })
  }
}

struct World {
  system: ActorSystem,
  child: ActorRef,
  failure: Failure,
  decisions: Decisions,
  unwound: bool,
}

impl World {
  /// Starts the child in a new system, and lets it fail.
  fn start_and_fail(failure: Failure, propagation: Propagation) -> Self {
    let deployments = (failure == Failure::RefusedRoutee).then(|| {
      let refused =
        DeploymentSection { dispatcher: ABSENT_DISPATCHER.to_string().into(), ..DeploymentSection::empty() };
      ("/parent/child/*".to_string(), refused)
    });
    let deployer = Deployer::from_sections(deployments).expect("a valid deployment");
    let mut system = ActorSystem::with_setup(
      "RunFailureTypes",
      Arc::new(NoCatcherBoundary::new()),
      ActorSystemSetup::empty().with_setup(deployer),
    );
    let foreign = Arc::new(Mutex::new(None));
    let owned = Arc::clone(&foreign);
    system.actor_of(Props::new(move || Owner(Arc::clone(&owned))));
    system.run_until_idle();
    let child = failing_child(failure, propagation, &foreign);
    let (slot, decisions) = (Arc::new(Mutex::new(None)), Decisions::default());
    let (filled, noted) = (Arc::clone(&slot), Arc::clone(&decisions));
    let parent =
      Props::new(move || Parent { child: child.clone(), slot: Arc::clone(&filled), decisions: Arc::clone(&noted) });
    system.actor_of_named(parent, "parent").expect("a free name");
    system.run_until_idle();
    let child = slot.lock().expect("the slot").clone().expect("the parent started its child");
    let mut world = Self { system, child, failure, decisions, unwound: false };
    // The backoff supervisor has failed in its start.
    if failure != Failure::RefusedChild {
      world.fail();
    }
    world
  }

  fn fail(&mut self) {
    let nobody = self.system.dead_letters();
    if self.failure == Failure::RefusedRoutee {
      self.child.tell(AdjustPoolSize::new(1), nobody);
    } else {
      self.child.tell(Fail, nobody);
    }
    self.unwound = panic::catch_unwind(AssertUnwindSafe(|| self.system.run_until_idle())).is_err();
  }

  fn observed(&self) -> Observed {
    let decisions = self.decisions.lock().expect("the decisions");
    Observed {
      cause: decisions.last().copied().unwrap_or(Cause::Nothing),
      decisions: decisions.len(),
      child: if self.system.is_actor_terminated(&self.child) { Child::Stopped } else { Child::Running },
      unwound: self.unwound,
    }
  }
}

/// The failures that a replay compared, each with the number of times one child had it.
type Compares = BTreeSet<(Failure, usize)>;

struct RunFailures {
  propagation: Propagation,
  trail: Rc<RefCell<Trail>>,
  compares: Rc<RefCell<Compares>>,
  world: Option<World>,
}

impl ReplayDriver for RunFailures {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state", "observed"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => self.world = None,
      | "startAndFail" | "mutantPanics" | "mutantErasesType" => {
        let picked = step.nondet_pick("failure").ok_or_else(|| io::Error::other("the step picks no failure"))?;
        self.world = Some(World::start_and_fail(Failure::deserialize(picked.clone())?, self.propagation));
      },
      | "failAgain" => self.world.as_mut().expect("a started child").fail(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    if let Some(world) = &self.world {
      self.compares.borrow_mut().insert((world.failure, world.observed().decisions));
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let before = Observed { cause: Cause::Nothing, decisions: 0, child: Child::NotStarted, unwound: false };
    Ok(Compared::observed(self.world.as_ref().map_or(before, World::observed), &self.trail))
  }
}

impl State<RunFailures> for Compared<Observed> {
  fn from_driver(driver: &RunFailures) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RunFailures {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step` with children that pass their refusals on by `propagation`. Returns
/// what was compared, and where the actors leave the model.
fn replay(step: &str, mode: ReplayMode, propagation: Propagation) -> (Compares, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let compares = Rc::<RefCell<Compares>>::default();
  let driver = RunFailures { propagation, trail: Rc::clone(&trail), compares: Rc::clone(&compares), world: None };
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x3040".to_string(),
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
  (compares.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (compares, differences) = replay("step", mode, Propagation::Typed);
  assert!(differences.is_empty(), "the actors left the model: {differences:#?}");
  let once = Failure::ALL.map(|failure| (failure, 1));
  let twice = Failure::ALL.into_iter().filter(|failure| *failure != Failure::RefusedChild).map(|failure| (failure, 2));
  assert_eq!(compares, once.into_iter().chain(twice).collect(), "each failure, and again after each resume");
}

/// The actors leave each broken model at its own step, for every failure.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let after_each_failure = |found: &dyn Fn(Failure, &str) -> Differences| -> Differences {
    Failure::ALL.into_iter().flat_map(|failure| found(failure, &format!("{:?}", Cause::Typed(failure)))).collect()
  };
  // The supervisor stops the child for one failure, and resumes it after each other one.
  let panics = after_each_failure(&|failure, typed| {
    let mut found = vec![("cause", "Nothing", typed), ("decisions", "0", "1"), ("unwound", "true", "false")];
    if failure == Failure::RefusedChild {
      found.push(("child", "Running", "Stopped"));
    }
    differences_after("mutantPanics", &found)
  });
  let erases = after_each_failure(&|failure, typed| {
    let mut found = vec![("cause", "TextOnly", typed)];
    if failure != Failure::RefusedChild {
      found.push(("child", "Stopped", "Running"));
    }
    differences_after("mutantErasesType", &found)
  });
  for (walk, expected) in [("mutantStepPanics", panics), ("mutantStepErasesType", erases)] {
    let differences = replay(walk, mode, Propagation::Typed).1;
    assert_eq!(differences, expected, "{walk}: the action and the fields in which the actors differ");
  }
}

/// A child that panics or drops the type leaves the correct model, in the two failures that it
/// passes on itself.
fn assert_rejects_each_broken_child(mode: ReplayMode) {
  let passed_on = ["Typed(WatchConflict)", "Typed(ForeignFunctionRef)"];
  let panics =
    passed_on.map(|typed| [("cause", typed, "Nothing"), ("decisions", "1", "0"), ("unwound", "false", "true")]);
  let erases = passed_on.map(|typed| [("cause", typed, "TextOnly"), ("child", "Running", "Stopped")]);
  for (propagation, expected) in [
    (Propagation::Panic, panics.iter().flat_map(|found| differences_after("startAndFail", found)).collect()),
    (
      Propagation::Text,
      erases.iter().flat_map(|found| differences_after("startAndFail", found)).collect::<Differences>(),
    ),
  ] {
    let differences = replay("step", mode, propagation).1;
    assert_eq!(differences, expected, "{propagation:?}: the action and the fields in which the child differs");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn run_failures_match_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn run_failures_reject_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
  assert_rejects_each_broken_child(mode_of_the_run());
}

#[test]
fn run_failures_match_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn run_failures_reject_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
  assert_rejects_each_broken_child(ReplayMode::Cache);
}
