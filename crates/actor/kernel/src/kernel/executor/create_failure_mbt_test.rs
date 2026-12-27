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

//! Replays `specs/boundary/create_failure_boundary.qnt` on a real [`Executor`].
//!
//! Each step is a message that the mailbox of the child hands to its cell: its own
//! `Create`, one that carries a failure, or a message whose handling raises the
//! failure. The child of the child is on a pool that runs only when the model says
//! that it ends. After each step the replay compares what the supervisor was told,
//! how many instances were made, and what became of the child.
//!
//! The runs of the spec are replayed twice: by hand, and on threads that run each
//! mailbox as soon as its dispatcher schedules it. A work item that nobody schedules
//! is found only there, because `run_until_idle` looks for work of its own accord.

use alloc::format;
use alloc::string::ToString;
use core::result;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{runner::run_test, Config, Driver, Result, State, Step};
use serde::Deserialize;

use super::pooled_ticket_test::{executor_set_up, HeldPool};
use super::*;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use crate::kernel::tests::{
  assert_all_rejected, dilated, named_mbt_config, rejected_as_named, run_mbt, StdLockFactory,
};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/create_failure_boundary.qnt";
const SEED: &str = "0x2933";
const SAMPLES: usize = 60;
const STEPS: usize = 4;
/// The dispatcher of the child of the child.
const HELD: &str = "held";
/// The dispatcher of the child when threads run it.
const CHILD: &str = "child";
const START_FAILS: &str = "the start fails";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Cell {
  Unstarted,
  Alive,
  WaitsToCreate,
  WaitsToEnd,
  Ended,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Told {
  Nothing,
  StartFailed,
  ThrownBare,
  NamesItself,
  NamesAnother,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  cell: Cell,
  last: Told,
  raised: usize,
  told: usize,
  made: usize,
}

/// Whose failure the child raises when it handles the message.
struct Raise(ActorRef);

/// What the first start of the child throws.
#[derive(Clone, Copy)]
enum StartThrows {
  Failure,
  /// An initialization failure of its own.
  Initialization,
}

/// Fails its first start, once it has made a child, when it is told to.
struct Child {
  fails: Arc<Mutex<Option<StartThrows>>>,
}

impl Actor for Child {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    let Some(throws) = self.fails.lock().unwrap().take() else {
      return Ok(());
    };
    context.actor_of(Props::new(|| Idle).with_dispatcher(HELD), "held").unwrap();
    Err(match throws {
      | StartThrows::Failure => ActorError::message(START_FAILS),
      | StartThrows::Initialization => {
        ActorInitializationError::from_parts(Some(context.self_ref()), String::from(START_FAILS), None).into()
      },
    })
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    match message.downcast_ref::<Raise>() {
      | Some(Raise(named)) => Err(failure_of(named).into()),
      | None => Ok(()),
    }
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

/// The kind of a failure, the path that it names, its text, and its value.
type Decided = (FailureKind, Option<String>, String, Option<ActorInitializationError>);

/// Restarts a child whose own start failed, stops every other one, and notes what
/// it was told.
#[derive(Clone, Default)]
struct Supervisor {
  told: Arc<Mutex<Vec<Decided>>>,
}

impl Actor for Supervisor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let told = Arc::clone(&self.told);
    SupervisorStrategy::one_for_one(5).with_decider(move |_: &ActorRef, cause: &FailureCause| {
      let text = cause.message().unwrap_or_default().to_string();
      let is_start = text.contains(START_FAILS);
      let error = cause.with_ref(ActorInitializationError::clone).expect("nobody else reads it");
      told.lock().unwrap().push((cause.kind(), cause.actor_path().map(|path| path.to_string()), text, error));
      if is_start {
        Directive::Restart
      } else {
        Directive::Stop
      }
    })
  }
}

fn failure_of(named: &ActorRef) -> ActorInitializationError {
  ActorInitializationError::from_parts(Some(named.clone()), String::from("carried"), None)
}

fn mismatch(what: &str) -> io::Error {
  io::Error::other(what)
}

/// Counts the tasks that threads have not finished.
#[derive(Default)]
struct Unfinished {
  tasks: Mutex<usize>,
  changed: Condvar,
}

impl Unfinished {
  fn run(self: &Arc<Self>, task: Runnable) {
    *self.tasks.lock().unwrap() += 1;
    let unfinished = Arc::clone(self);
    thread::spawn(move || {
      task.run();
      *unfinished.tasks.lock().unwrap() -= 1;
      unfinished.changed.notify_all();
    });
  }

  /// Waits until no task runs. A task counts from the moment it is scheduled, and one
  /// that schedules another is not finished yet, so nothing is left to happen then.
  fn wait_for_rest(&self) {
    let limit = dilated(Duration::from_secs(20));
    let tasks = self.tasks.lock().unwrap();
    let (tasks, _) = self.changed.wait_timeout_while(tasks, limit, |tasks| *tasks > 0).unwrap();
    assert_eq!(*tasks, 0, "the threads come to rest");
  }
}

/// A pool that runs each task on a thread of its own, once its gate is open.
#[derive(Clone)]
struct GatedThreads {
  /// The tasks that wait for the gate, or `None` once it is open.
  waiting: Arc<Mutex<Option<Vec<Runnable>>>>,
  unfinished: Arc<Unfinished>,
}

impl GatedThreads {
  fn closed(unfinished: &Arc<Unfinished>) -> Self {
    Self { waiting: Arc::new(Mutex::new(Some(Vec::new()))), unfinished: Arc::clone(unfinished) }
  }

  fn open(&self) {
    let waiting = self.waiting.lock().unwrap().take();
    waiting.into_iter().flatten().for_each(|task| self.unfinished.run(task));
  }
}

impl DispatcherExecutor for GatedThreads {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    match self.waiting.lock().unwrap().as_mut() {
      | Some(waiting) => waiting.push(task),
      | None => self.unfinished.run(task),
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for GatedThreads {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// What runs the mailboxes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Runs {
  #[default]
  ByHand,
  OnThreads,
}

/// The pools of the child and of the child of the child.
enum Pools {
  ByHand(HeldPool),
  OnThreads { child: GatedThreads, held: GatedThreads },
}

impl Pools {
  fn new(runs: Runs) -> (Self, Dispatchers) {
    let (defaults, throughput) = (Dispatchers::with_defaults(), Throughput::new(5));
    if runs == Runs::ByHand {
      let pool = HeldPool::default();
      let dispatchers = defaults.with_executor(HELD, Arc::new(pool.clone()), throughput);
      return (Self::ByHand(pool), dispatchers);
    }
    let unfinished = Arc::new(Unfinished::default());
    let (open, child, held) =
      (GatedThreads::closed(&unfinished), GatedThreads::closed(&unfinished), GatedThreads::closed(&unfinished));
    open.open();
    let dispatchers = defaults
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(open), throughput)
      .with_executor(CHILD, Arc::new(child.clone()), throughput)
      .with_executor(HELD, Arc::new(held.clone()), throughput);
    (Self::OnThreads { child, held }, dispatchers)
  }

  fn dispatcher_of_child(&self) -> &'static str {
    match self {
      | Self::ByHand(_) => DEFAULT_DISPATCHER_ID,
      | Self::OnThreads { .. } => CHILD,
    }
  }

  /// Lets the child start.
  fn release_child(&self) {
    if let Self::OnThreads { child, .. } = self {
      child.open();
    }
  }

  fn release_held(&self) {
    match self {
      | Self::ByHand(pool) => while pool.run_next() {},
      | Self::OnThreads { held, .. } => held.open(),
    }
  }

  /// Runs `executor` by hand, or waits for the threads that do.
  fn settle(&self, executor: &Executor) {
    match self {
      | Self::ByHand(_) => executor.run_until_idle(),
      | Self::OnThreads { child, .. } => child.unfinished.wait_for_rest(),
    }
  }
}

struct CreateFailure {
  executor: Arc<Executor>,
  pools: Pools,
  supervisor: Supervisor,
  parent: ActorRef,
  child: ActorRef,
  fails: Arc<Mutex<Option<StartThrows>>>,
  made: Arc<AtomicUsize>,
  raised: usize,
}

impl CreateFailure {
  fn new(runs: Runs) -> Self {
    let (pools, dispatchers) = Pools::new(runs);
    let setup = ActorSystemSetup::empty().with_setup(dispatchers);
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = executor_set_up(None, "CreateFailure", &boundary, setup, Arc::new(StdLockFactory));
    let supervisor = Supervisor::default();
    let actor = supervisor.clone();
    let parent = executor.try_spawn_user(Props::new(move || actor.clone()), Some("parent")).unwrap();
    pools.settle(&executor);
    let (fails, made) = (Arc::new(Mutex::new(None)), Arc::new(AtomicUsize::new(0)));
    let (first_fails, count) = (Arc::clone(&fails), Arc::clone(&made));
    let props = Props::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
      Child { fails: Arc::clone(&first_fails) }
    })
    .with_dispatcher(pools.dispatcher_of_child());
    let child = executor.spawn_named_child(&parent, props, "child").unwrap();
    Self { executor, pools, supervisor, parent, child, fails, made, raised: 0 }
  }

  /// Puts a `Create` with the failure of `named` into the mailbox. A child that has
  /// not started gets it in place of its own, as the cell of an actor with the wrong
  /// queue does (`dungeon/Dispatch.scala:90-103`).
  fn create_with(&mut self, named: &ActorRef) {
    self.raised += 1;
    let create = SystemMessage::Create { failure: Some(failure_of(named)) };
    if self.cell() == Cell::Unstarted {
      let mailbox = self.executor.mailbox_of(&self.child).unwrap();
      mailbox.replace_system_messages(create);
    } else {
      self.executor.send_system_message(&self.child, create);
    }
  }

  fn start_throws(&mut self, throws: StartThrows) {
    self.raised += 1;
    *self.fails.lock().unwrap() = Some(throws);
  }

  fn receive_from(&mut self, named: &ActorRef) {
    self.raised += 1;
    self.child.tell(Raise(named.clone()), self.child.no_sender());
  }

  fn apply(&mut self, action: &str) -> Result {
    let (child, parent) = (self.child.clone(), self.parent.clone());
    match action {
      | "Start" | "Rests" => {},
      | "StartFails" => self.start_throws(StartThrows::Failure),
      | "StartRaisesInitialization" => self.start_throws(StartThrows::Initialization),
      | "CreateNamesItself" => self.create_with(&child),
      | "CreateNamesAnother" => self.create_with(&parent),
      | "ReceiveNamesItself" => self.receive_from(&child),
      | "ReceiveNamesAnother" => self.receive_from(&parent),
      | "ChildEnds" => self.pools.release_held(),
      | other => return Err(mismatch(&format!("unexpected action `{other}`")).into()),
    }
    self.pools.release_child();
    self.pools.settle(&self.executor);
    Ok(())
  }

  fn cell(&self) -> Cell {
    let Some(mailbox) = self.executor.mailbox_of(&self.child) else {
      return Cell::Ended;
    };
    if self.executor.is_terminating(&self.child) {
      Cell::WaitsToEnd
    } else if self.executor.is_waiting(&self.child) {
      Cell::WaitsToCreate
    } else if mailbox.with_cell_mut(|cell| cell.is_created()) == Some(true) {
      Cell::Alive
    } else {
      Cell::Unstarted
    }
  }

  /// Returns what the supervisor was told last. The text begins with the path that
  /// the failure names (`Actor.scala:203-204`).
  fn last_told(&self) -> Told {
    let told = self.supervisor.told.lock().unwrap();
    let Some((kind, named, text, error)) = told.last() else {
      return Told::Nothing;
    };
    assert_eq!(*kind, FailureKind::Initialization);
    let named = named.clone().expect("the failure names an actor");
    let Some(error) = error else {
      return Told::ThrownBare;
    };
    assert_eq!(*text, error.to_string());
    if let Some(thrown) = error.cause() {
      // `create` raises its own failure around what the start threw (`ActorCell.scala:694-699`).
      assert_eq!(error.actor(), Some(&self.child));
      assert!(text.starts_with(&format!("{named}: exception during creation, root cause message: [")), "{text}");
      assert!(thrown.to_string().ends_with(START_FAILS), "{thrown}");
      return Told::StartFailed;
    }
    assert!([format!("{named}: carried"), format!("{named}: {START_FAILS}")].contains(text), "{text}");
    if named == self.child.path().to_string() {
      Told::NamesItself
    } else {
      assert_eq!(named, self.parent.path().to_string());
      Told::NamesAnother
    }
  }

  fn seen(&self) -> Seen {
    Seen {
      cell: self.cell(),
      last: self.last_told(),
      raised: self.raised,
      told: self.supervisor.told.lock().unwrap().len(),
      made: self.made.load(Ordering::SeqCst),
    }
  }
}

#[derive(Default)]
struct CreateFailureDriver {
  runs: Runs,
  system: Option<CreateFailure>,
}

impl CreateFailureDriver {
  fn new(runs: Runs) -> Self {
    Self { runs, system: None }
  }
}

impl ReplayDriver for CreateFailureDriver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" {
      self.system = Some(CreateFailure::new(self.runs));
      return Ok(());
    }
    self.system.as_mut().ok_or_else(|| mismatch("the trace has not begun"))?.apply(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(self.system.as_ref().ok_or_else(|| mismatch("the trace has not begun"))?.seen())
  }
}

impl Driver for CreateFailureDriver {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<CreateFailureDriver> for Seen {
  fn from_driver(driver: &CreateFailureDriver) -> Result<Self> {
    driver.observe_state()
  }
}

/// Returns what the replay sees after `actions`, which is the same by hand and on threads.
fn after(actions: &[&str]) -> Seen {
  let [by_hand, on_threads] = [Runs::ByHand, Runs::OnThreads].map(|runs| {
    let mut system = CreateFailure::new(runs);
    for action in actions {
      system.apply(action).unwrap();
    }
    system.seen()
  });
  assert_eq!(on_threads, by_hand, "{actions:?}");
  by_hand
}

/// `create` throws what `Create` carries before it looks at anything else
/// (`ActorCell.scala:668`), also in an actor that lives or waits for its children.
#[test]
fn a_carried_failure_is_raised_in_every_state_of_the_actor() {
  let (cell, last) = (Cell::Ended, Told::NamesItself);
  assert_eq!(after(&["CreateNamesItself"]), Seen { cell, last, raised: 1, told: 1, made: 0 });
  assert_eq!(after(&["Start", "CreateNamesItself"]), Seen { cell, last, raised: 1, told: 1, made: 1 });
  let waits = Seen { cell: Cell::WaitsToCreate, last: Told::StartFailed, raised: 1, told: 1, made: 1 };
  assert_eq!(after(&["StartFails"]), waits);
  assert_eq!(after(&["StartRaisesInitialization"]), waits);
  let told = Seen { cell: Cell::WaitsToEnd, last, raised: 2, told: 2, made: 1 };
  assert_eq!(after(&["StartFails", "CreateNamesItself"]), told);
  assert_eq!(after(&["StartFails", "CreateNamesItself", "ChildEnds"]), Seen { cell, ..told });
  assert_eq!(after(&["StartFails", "ChildEnds"]), Seen { cell: Cell::Alive, made: 2, ..waits });
}

/// `getActor` is the actor that the exception was made with (`Actor.scala:198-210`).
#[test]
fn a_raised_failure_names_the_actor_that_it_was_made_with() {
  let (cell, last) = (Cell::Ended, Told::NamesAnother);
  assert_eq!(after(&["Start", "ReceiveNamesAnother"]), Seen { cell, last, raised: 1, told: 1, made: 1 });
}

/// The same for the exception that `Create` carries.
#[test]
fn a_carried_failure_names_the_actor_that_it_was_made_with() {
  let (cell, last) = (Cell::Ended, Told::NamesAnother);
  assert_eq!(after(&["CreateNamesAnother"]), Seen { cell, last, raised: 1, told: 1, made: 0 });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn create_failure_mbt() {
  for run in [
    "aCreateWithAFailureMakesNoActorTest",
    "aCarriedFailureKeepsItsActorTest",
    "aLiveActorRaisesTheCarriedFailureTest",
    "aWaitingActorRaisesTheCarriedFailureTest",
    "aRestartedStartWaitsForItsChildTest",
    "aStartThatRaisesInitializationIsWrappedTest",
    "aRaisedFailureKeepsItsActorTest",
    "aRaisedFailureNamesItsOwnActorTest",
  ] {
    for runs in [Runs::ByHand, Runs::OnThreads] {
      if let Err(err) = replay_run(run, CreateFailureDriver::new(runs)) {
        panic!("{run} {runs:?}: {err:#}");
      }
    }
  }
  run_mbt("create_failure_mbt", SPEC, None, SEED, SAMPLES, STEPS, CreateFailureDriver::default());
}

/// Replays the run `run` of the spec, from the cache when the mode says so.
fn replay_run<D>(run: &str, driver: D) -> Result
where
  D: Driver + ReplayDriver<State = <D as Driver>::State>,
{
  let config = named_mbt_config(SPEC, run, SEED);
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
}

// Negative controls: each mutant of the model breaks one rule, and the real actor must
// reject its run after the action that breaks it, on what the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn create_failure_mbt_rejects_each_mutant() {
  type Differs = fn(&Seen, &Seen) -> bool;
  let controls: [(&str, &str, Differs); 7] = [
    ("mutantDropWhileWaitingTest", "CreateNamesItself", |model, rust| {
      (model.told, rust.told, model.cell, rust.cell) == (1, 2, Cell::WaitsToCreate, Cell::WaitsToEnd)
    }),
    ("mutantDropWhileAliveTest", "CreateNamesItself", |model, rust| {
      (model.told, rust.told, model.cell, rust.cell) == (0, 1, Cell::Alive, Cell::Ended)
    }),
    ("mutantMakeTheActorTest", "CreateNamesItself", |model, rust| {
      (model.made, rust.made, model.told, rust.told) == (1, 0, 0, 1)
    }),
    ("mutantCreateRenamesTest", "CreateNamesAnother", |model, rust| {
      (model.last, rust.last) == (Told::NamesItself, Told::NamesAnother)
    }),
    ("mutantStartIsBareTest", "StartFails", |model, rust| {
      (model.last, rust.last) == (Told::ThrownBare, Told::StartFailed)
    }),
    ("mutantStartIsNotWrappedAgainTest", "StartRaisesInitialization", |model, rust| {
      (model.last, rust.last) == (Told::NamesItself, Told::StartFailed)
    }),
    ("mutantReceiveRenamesTest", "ReceiveNamesAnother", |model, rust| {
      (model.last, rust.last) == (Told::NamesItself, Told::NamesAnother)
    }),
  ];
  for runs in [Runs::ByHand, Runs::OnThreads] {
    assert_all_rejected(controls.into_iter().map(|(run, at, differs)| {
      rejected_as_named(run, CreateFailureDriver::new(runs), Some(at), differs, |observed| replay_run(run, observed))
    }));
  }
}
