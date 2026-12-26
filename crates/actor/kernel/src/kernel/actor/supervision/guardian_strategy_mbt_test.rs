// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which strategy decides when an actor below a guardian fails (#2606), and the replay
//! of `specs/guardian_strategy.qnt` on a real [`ActorSystem`].
//!
//! After each step of the replay the system runs until it is idle:
//!
//! - `init` starts a system. Its setup names a strategy that gives every failure the same
//!   answer, and its only logger is an actor or the standard output.
//! - `start` starts a worker below `/user` or `/system`.
//! - `failWorker` tells the worker to return an error, or kills it.
//! - `failListener` sends a dead letter, and the event sink panics when the listener logs
//!   it.
//! - `rest` does nothing.
//!
//! Then each worker is asked for the number of its instance. A worker that still waits for
//! its guardian does not answer.

use alloc::{format, vec};
use core::{
  any::Any,
  result::Result,
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::io;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use super::{ActorError, Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    logging::{EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    Actor, ActorContext, Kill, Props,
  },
  message::Message,
  sync::Arc,
  tests::{assert_rejects_mutants_at, pick_bool, pick_value, run_mbt, ChannelBoundary, TraceMutant},
};

const SPEC: &str = "../../crates/actor/kernel/specs/interface/guardian_strategy_contract.qnt";
const MAIN: Option<&str> = Some("guardian_strategy");
const SEED: &str = "0x2606";
const SAMPLES: usize = 200;
const STEPS: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Guardian {
  User,
  System,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  #[serde(rename = "DResume")]
  Resume,
  #[serde(rename = "DRestart")]
  Restart,
  #[serde(rename = "DStop")]
  Stop,
  #[serde(rename = "DEscalate")]
  Escalate,
}

impl Answer {
  const ALL: [Self; 4] = [Self::Resume, Self::Restart, Self::Stop, Self::Escalate];

  const fn directive(self) -> Directive {
    match self {
      | Self::Resume => Directive::Resume,
      | Self::Restart => Directive::Restart,
      | Self::Stop => Directive::Stop,
      | Self::Escalate => Directive::Escalate,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Failure {
  Throws,
  Killed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Worker {
  Absent,
  Runs(usize),
  Ended,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  below_user: Worker,
  below_system: Worker,
  listens: bool,
  down: bool,
}

struct Fail;

struct WhoRuns;

/// Tells the number of its instance, or fails.
struct Counting {
  instance: usize,
  told: Arc<AtomicUsize>,
}

impl Actor for Counting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Fail>() {
      return Err(ActorError::message("Failure"));
    }
    self.told.store(self.instance, Ordering::SeqCst);
    Ok(())
  }
}

/// Panics at the next information that is logged, if it has been told to.
#[derive(Default)]
struct Sink {
  fails: AtomicBool,
}

impl EventSink for Sink {
  fn publish(&self, event: &dyn LogEvent) {
    assert!(event.level() != LogLevel::Info || !self.fails.swap(false, Ordering::SeqCst), "Failure");
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct World {
  system: ActorSystem,
  sink: Arc<Sink>,
  listener: ActorRef,
  /// Each worker with the number that it has told last.
  workers: [Option<(ActorRef, Arc<AtomicUsize>)>; 2],
  seen: ModelState,
}

/// Gives every failure the same answer.
fn always(answer: Answer) -> SupervisorStrategy {
  SupervisorStrategy::default_strategy().with_decider(move |_, _| answer.directive())
}

impl World {
  fn new(answer: Answer, has_logger: bool) -> Self {
    let logger = if has_logger { LoggerSpec::default_logger() } else { LoggerSpec::standard_out_logger() };
    let setup = ActorSystemSetup::empty()
      .with_setup(GuardianSupervisorStrategy::new(move || always(answer)))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![logger]));
    Self::with_setup(setup)
  }

  fn with_setup(setup: ActorSystemSetup) -> Self {
    let mut system = ActorSystem::with_setup("Home", Arc::new(ChannelBoundary::new()), setup);
    let sink = Arc::new(Sink::default());
    system.set_event_sink(sink.clone());
    system.run_until_idle();
    let listener = system.resolve_actor_ref(&system.system_guardian().path().with_child("deadLetterListener"));
    let seen = ModelState { below_user: Worker::Absent, below_system: Worker::Absent, listens: true, down: false };
    let mut world = Self { system, sink, listener, workers: [None, None], seen };
    world.look();
    world
  }

  fn start(&mut self, guardian: Guardian) {
    let (instances, told) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
    let answers = Arc::clone(&told);
    let props = Props::new(move || Counting {
      instance: instances.fetch_add(1, Ordering::SeqCst) + 1,
      told: Arc::clone(&answers),
    });
    let worker = match guardian {
      | Guardian::User => self.system.actor_of_named(props, "worker"),
      | Guardian::System => self.system.system_actor_of(props, "worker"),
    };
    self.workers[guardian as usize] = Some((worker.expect("the guardian takes the worker"), told));
    self.look();
  }

  fn fail(&mut self, guardian: Guardian, failure: Failure) {
    let (worker, _) = self.workers[guardian as usize].clone().expect("the worker has been started");
    match failure {
      | Failure::Throws => worker.tell(Fail, self.system.dead_letters()),
      | Failure::Killed => worker.tell(Kill, self.system.dead_letters()),
    }
    self.look();
  }

  fn fail_listener(&mut self) {
    self.sink.fails.store(true, Ordering::SeqCst);
    let dead_letters = self.system.dead_letters();
    dead_letters.tell(WhoRuns, dead_letters.clone());
    self.system.run_until_idle();
    assert!(!self.sink.fails.load(Ordering::SeqCst), "the listener has logged the dead letter");
    self.look();
  }

  /// Runs the system until it is idle, and looks at it.
  fn look(&mut self) {
    self.system.run_until_idle();
    self.seen = ModelState {
      below_user: self.worker(Guardian::User),
      below_system: self.worker(Guardian::System),
      listens: !self.system.is_actor_terminated(&self.listener),
      down: self.system.is_terminated(),
    };
  }

  fn worker(&mut self, guardian: Guardian) -> Worker {
    let Some((worker, told)) = self.workers[guardian as usize].clone() else {
      return Worker::Absent;
    };
    if self.system.is_actor_terminated(&worker) {
      return Worker::Ended;
    }
    told.store(0, Ordering::SeqCst);
    worker.tell(WhoRuns, self.system.dead_letters());
    self.system.run_until_idle();
    Worker::Runs(told.load(Ordering::SeqCst))
  }
}

/// The setup names the strategy of `/user` alone. `/system` keeps its own, whichever child
/// it got first (`ActorRefProvider.scala:539`, `:598`).
#[test]
fn a_failing_system_actor_is_restarted_whatever_the_setup_names() {
  for answer in Answer::ALL {
    for has_logger in [false, true] {
      let mut world = World::new(answer, has_logger);
      world.start(Guardian::System);
      world.fail(Guardian::System, Failure::Throws);
      let when = format!("the setup names {answer:?}, an actor among the loggers: {has_logger}");
      assert_eq!((world.seen.below_system, world.seen.down), (Worker::Runs(2), false), "{when}");
    }
  }
}

/// A child that is given a strategy of its own keeps it for itself, also when it is the first
/// one below `/system`.
#[test]
fn a_failing_system_actor_is_restarted_whatever_the_first_child_was_given() {
  for answer in Answer::ALL {
    let setup = ActorSystemSetup::empty()
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let mut world = World::with_setup(setup);
    let guardian = world.system.system_guardian();
    let first = Props::new(|| Counting { instance: 1, told: Arc::default() });
    world.system.downgrade().spawn_child(&guardian, first, Some("first"), always(answer));

    world.start(Guardian::System);
    world.fail(Guardian::System, Failure::Throws);
    assert_eq!((world.seen.below_system, world.seen.down), (Worker::Runs(2), false), "the first child got {answer:?}");
  }
}

/// The listener is a system actor like any other (`ActorSystem.scala:1100`).
#[test]
fn a_failing_dead_letter_listener_goes_on_whatever_the_setup_names() {
  for answer in Answer::ALL {
    for has_logger in [false, true] {
      let mut world = World::new(answer, has_logger);
      world.fail_listener();
      let when = format!("the setup names {answer:?}, an actor among the loggers: {has_logger}");
      assert_eq!((world.seen.listens, world.seen.down), (true, false), "{when}");
    }
  }
}

impl State<World> for ModelState {
  fn from_driver(world: &World) -> ReplayResult<Self> {
    Ok(world.seen.clone())
  }
}

impl ReplayDriver for World {
  type State = ModelState;

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "init" => *self = Self::new(pick_value(step, "answer")?, pick_bool(step, "logger")?),
      | "start" => self.start(pick_value(step, "guardian")?),
      | "failWorker" => self.fail(pick_value(step, "guardian")?, pick_value(step, "failure")?),
      | "failListener" => self.fail_listener(),
      | "rest" => self.look(),
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for World {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// What a replay is before its first step.
fn nobody() -> World {
  World::new(Answer::Resume, false)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_strategy_matches_quint_spec() {
  run_mbt("guardian_strategy_matches_quint_spec", SPEC, MAIN, SEED, SAMPLES, STEPS, nobody());
}

type Mutant = TraceMutant<'static, ModelState>;

/// How the model answers a worker that has failed.
const ANSWER: &str = "val answer = answerOf(guardian, failure)";

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn guardian_strategy_rejects_each_mutant() {
  assert_rejects_mutants_at(
    "guardian_strategy_matches_quint_spec",
    SPEC,
    MAIN,
    (SEED, SAMPLES, STEPS),
    &[
      (
        Mutant {
          name: "the-first-child-decides-for-system",
          from: ANSWER,
          to: "val answer = if (guardian == User or not(hasLogger)) configured else defaultAnswer(failure)",
          differs: |model, rust| model.below_system != rust.below_system || model.down && !rust.down,
        },
        "failWorker",
      ),
      (
        Mutant {
          name: "the-setup-decides-for-both",
          from: ANSWER,
          to: "val answer = configured",
          differs: |model, rust| model.below_system != rust.below_system || model.down && !rust.down,
        },
        "failWorker",
      ),
      (
        Mutant {
          name: "the-setup-decides-for-none",
          from: ANSWER,
          to: "val answer = defaultAnswer(failure)",
          differs: |model, rust| model.below_user != rust.below_user || !model.down && rust.down,
        },
        "failWorker",
      ),
      (
        Mutant {
          name: "a-guardian-that-escalates-goes-on",
          from: "goOn(guardian, workerBelow(guardian).after(answer), listens, answer == DEscalate)",
          to: "goOn(guardian, workerBelow(guardian).after(answer), listens, false)",
          differs: |model, rust| !model.down && rust.down,
        },
        "failWorker",
      ),
      (
        Mutant {
          name: "the-setup-decides-for-the-listener",
          from: "val answer = answerOf(System, Throws)",
          to: "val answer = configured",
          differs: |model, rust| !model.listens && rust.listens,
        },
        "failListener",
      ),
    ],
    nobody,
  );
}
