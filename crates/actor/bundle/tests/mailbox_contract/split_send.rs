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

//! Replays `mailbox_split_send_impl.qnt`: the two parts of a send to an actor,
//! and the runs of the actor that come between them (#101).
//!
//! Three threads send through the public `tell`, and the actor runs on the
//! threads of a pool. Nobody drives the system once the actor has started. The
//! replay stops the threads where the kernel calls a port or the actor:
//!
//! - A sender whose push says that the actor may need a run enters the failure
//!   catcher and is held there, with its message on the queue. A sender that
//!   finds the actor busy never comes there, and its `tell` returns.
//! - A thread of the pool that has got a run waits before it begins it.
//! - The actor waits while it handles a message.
//!
//! The dispatcher has a throughput of 1, so each run handles one message and
//! hands out the next run when it finds another.

use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet},
  io,
  rc::Rc,
  result,
  sync::{Arc, Condvar, Mutex, MutexGuard},
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{
  supervision::{FailureCatcher, RunOutcome},
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/impl/mailbox_split_send_impl.qnt";
const SEED: &str = "0x101";
const DISPATCHER: &str = "one-message-per-run";
/// Only a walk that hangs waits so long.
const LIMIT: Duration = Duration::from_secs(60);

type Name = &'static str;

const SENDERS: [Name; 3] = ["s1", "s2", "s3"];
const HELD: &str = "Held";
const RETURNED: &str = "Returned";

thread_local! {
  /// Whose message this thread sends, until the failure catcher has seen it.
  static SENDS: Cell<Option<Name>> = const { Cell::new(None) };
  /// Whether this thread runs what the dispatcher has handed out.
  static IN_A_RUN: Cell<bool> = const { Cell::new(false) };
}

/// Where the threads of a walk are, and what the replay has let them do.
#[derive(Default)]
struct Desk {
  /// Nobody waits for the replay, as before a walk and after it.
  open: bool,
  started: bool,
  phases: BTreeMap<Name, &'static str>,
  /// The held senders that may go on.
  released: BTreeSet<Name>,
  /// The runs that have not begun.
  submitted: usize,
  running: usize,
  /// How many runs may begin.
  permits: usize,
  handling: bool,
  /// The actor may return from the message that it handles.
  finishes: bool,
  taken: Vec<Name>,
}

struct Floor {
  desk: Mutex<Desk>,
  changed: Condvar,
  limit: Duration,
}

impl Floor {
  fn new() -> Self {
    let desk = Desk { open: true, ..Desk::default() };
    Self { desk: Mutex::new(desk), changed: Condvar::new(), limit: TestTimeFactor::from_env().dilated(LIMIT) }
  }

  fn desk(&self) -> MutexGuard<'_, Desk> {
    self.desk.lock().expect("no thread panics at the desk")
  }

  fn change(&self, change: impl FnOnce(&mut Desk)) {
    change(&mut self.desk());
    self.changed.notify_all();
  }

  /// Holds a thread of the walk until the replay lets it go, and then notes
  /// what it does.
  fn hold(&self, may_go: impl Fn(&Desk) -> bool, goes: impl FnOnce(&mut Desk)) {
    let mut desk =
      self.changed.wait_while(self.desk(), |desk| !desk.open && !may_go(desk)).expect("no thread panics at the desk");
    goes(&mut desk);
    drop(desk);
    self.changed.notify_all();
  }

  /// Returns whether `done` came true. Only the replay calls it.
  fn reaches(&self, done: impl Fn(&Desk) -> bool) -> bool {
    let (_desk, waited) = self
      .changed
      .wait_timeout_while(self.desk(), self.limit, |desk| !done(desk))
      .expect("no thread panics at the desk");
    !waited.timed_out()
  }

  fn await_that(&self, what: &str, done: impl Fn(&Desk) -> bool) -> Result<()> {
    if self.reaches(done) {
      Ok(())
    } else {
      Err(io::Error::other(format!("{what}: this never comes")).into())
    }
  }
}

/// Holds each sender once, after its push and before it goes on to the
/// dispatcher.
struct HoldingCatcher {
  floor: Arc<Floor>,
  catcher: Arc<dyn FailureCatcher>,
}

impl FailureCatcher for HoldingCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    if let Some(name) = SENDS.take() {
      self.floor.change(|desk| {
        desk.phases.insert(name, HELD);
      });
      self.floor.hold(|desk| desk.released.contains(name), |_| {});
    }
    self.catcher.run(body)
  }
}

/// Makes the threads of `pool` wait before each run.
struct HoldingPool {
  floor: Arc<Floor>,
  pool: Arc<dyn DispatcherExecutorFactory>,
}

impl DispatcherExecutorFactory for HoldingPool {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(HoldingExecutor { floor: Arc::clone(&self.floor), executor: self.pool.create(name) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(HoldingExecutor { floor: Arc::clone(&self.floor), executor: self.pool.create_pinned(name) })
  }
}

struct HoldingExecutor {
  floor: Arc<Floor>,
  executor: Box<dyn DispatcherExecutor>,
}

impl DispatcherExecutor for HoldingExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), RejectedExecution> {
    self.floor.change(|desk| desk.submitted += 1);
    let floor = Arc::clone(&self.floor);
    self.executor.execute(Runnable::new(move || {
      floor.hold(
        |desk| desk.permits > 0,
        |desk| {
          desk.permits = desk.permits.saturating_sub(1);
          desk.submitted -= 1;
          desk.running += 1;
        },
      );
      IN_A_RUN.set(true);
      task.run();
      IN_A_RUN.set(false);
      floor.change(|desk| desk.running -= 1);
    }))
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}

/// A message that names its sender.
struct Job(Name);

struct Receiver(Arc<Floor>);

impl Actor for Receiver {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    self.0.change(|desk| desk.started = true);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    let Job(name) = message.downcast_ref().expect("the actor gets jobs only");
    assert!(IN_A_RUN.get(), "a thread of the dispatcher runs the actor");
    self.0.change(|desk| {
      desk.taken.push(name);
      desk.handling = true;
    });
    self.0.hold(
      |desk| desk.finishes,
      |desk| {
        desk.finishes = false;
        desk.handling = false;
      },
    );
    Ok(())
  }
}

/// The actor of one walk and the threads that send to it.
struct Scene {
  floor: Arc<Floor>,
  receiver: ActorRef,
  senders: Vec<JoinHandle<()>>,
  _system: ActorSystem,
}

impl Scene {
  fn new() -> Result<Self> {
    let floor = Arc::new(Floor::new());
    let boundary = ChannelBoundary::new();
    let pool = boundary.blocking_io_dispatcher_executor_factory().expect("the boundary has a thread pool");
    let pool = HoldingPool { floor: Arc::clone(&floor), pool };
    let catcher = boundary.failure_catcher().expect("the boundary catches panics");
    let catcher = HoldingCatcher { floor: Arc::clone(&floor), catcher };
    let dispatchers = Dispatchers::with_defaults().with_executor(DISPATCHER, Arc::new(pool), Throughput::new(1));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system =
      ActorSystem::with_setup_and_failure_catcher("SplitSend", Arc::new(boundary), setup, Arc::new(catcher));
    let watched = Arc::clone(&floor);
    let receiver = system.actor_of(Props::new(move || Receiver(Arc::clone(&watched))).with_dispatcher(DISPATCHER));
    system.run_until_idle();
    floor.await_that("the start of the actor", |desk| desk.started && desk.submitted == 0 && desk.running == 0)?;
    floor.change(|desk| desk.open = false);
    Ok(Self { floor, receiver, senders: Vec::new(), _system: system })
  }

  /// Sends the message of `name`, until its sender is held or has returned.
  fn send(&mut self, name: Name) -> Result<()> {
    let (floor, receiver) = (Arc::clone(&self.floor), self.receiver.clone());
    self.senders.push(thread::spawn(move || {
      SENDS.set(Some(name));
      receiver.tell(Job(name), receiver.no_sender());
      SENDS.set(None);
      floor.change(|desk| {
        desk.phases.insert(name, RETURNED);
      });
    }));
    self.floor.await_that("the push", |desk| desk.phases.contains_key(name))
  }

  /// Lets the held sender `name` go on to the dispatcher.
  fn dispatch(&self, name: Name) -> Result<()> {
    self.floor.change(|desk| {
      desk.released.insert(name);
    });
    self.floor.await_that("the return of a held sender", |desk| desk.phases.get(name) == Some(&RETURNED))
  }

  /// Lets a thread of the pool begin a run, until the actor has a message.
  fn start_run(&self) -> Result<()> {
    self.floor.change(|desk| desk.permits += 1);
    self.floor.await_that("the message of a run", |desk| desk.handling)
  }

  /// Lets the actor return from its message, until the thread has left the run.
  fn end_run(&self) -> Result<()> {
    self.floor.change(|desk| desk.finishes = true);
    self.floor.await_that("the end of a run", |desk| !desk.handling && desk.running == 0)
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.floor.change(|desk| desk.open = true);
    for sender in self.senders.drain(..) {
      drop(sender.join());
    }
    self.floor.reaches(|desk| desk.submitted == 0 && desk.running == 0);
  }
}

/// Where a walk first differs: the action, the field, and what the model and
/// the kernel have there.
type Difference = (String, &'static str, String, String);

#[derive(Debug, Default)]
struct Log {
  actions: BTreeSet<String>,
  action: String,
  /// Whether the walk under way has differed.
  differs: bool,
  /// The first difference of each walk that has one.
  differences: Vec<Difference>,
  /// How many sends returned while the actor handled a message.
  sends_to_a_busy_actor: usize,
  /// How many held senders went on after a run had taken their message.
  late_dispatches: usize,
}

#[derive(Deserialize)]
struct ModelSender {
  phase: String,
  turn: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  senders: BTreeMap<String, ModelSender>,
  submitted: i64,
  handling: bool,
}

#[derive(Deserialize)]
struct Model {
  st: ModelState,
}

/// What the replay sees of a state.
#[derive(Debug, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  /// The senders that have sent, and where each of them is.
  senders: String,
  submitted: String,
  handling: String,
  /// Whose messages the actor has got, in this order.
  taken: String,
  /// Set in what the kernel shows, not in a state of the model.
  log: Option<Rc<RefCell<Log>>>,
}

impl From<Model> for Observed {
  fn from(Model { st }: Model) -> Self {
    let sent = st.senders.iter().filter(|(_, sender)| sender.phase != "Idle");
    let taken: BTreeMap<i64, &String> =
      st.senders.iter().filter(|(_, sender)| sender.turn > 0).map(|(name, sender)| (sender.turn, name)).collect();
    Self {
      senders: listed(sent.map(|(name, sender)| format!("{name} {}", sender.phase))),
      submitted: st.submitted.to_string(),
      handling: st.handling.to_string(),
      taken: listed(taken.into_values().cloned()),
      log: None,
    }
  }
}

fn listed(items: impl Iterator<Item = String>) -> String {
  items.collect::<Vec<_>>().join(", ")
}

impl PartialEq for Observed {
  /// Notes the first difference of a walk and lets the replay go on, so that
  /// the test can name it.
  fn eq(&self, other: &Self) -> bool {
    let (model, kernel) = if self.log.is_none() { (self, other) } else { (other, self) };
    let mut log = kernel.log.as_ref().expect("the kernel's side has the log").borrow_mut();
    if log.differs {
      return true;
    }
    let difference = [
      ("senders", &model.senders, &kernel.senders),
      ("submitted", &model.submitted, &kernel.submitted),
      ("handling", &model.handling, &kernel.handling),
      ("taken", &model.taken, &kernel.taken),
    ]
    .into_iter()
    .find(|(_, expected, actual)| expected != actual);
    if let Some((field, expected, actual)) = difference {
      let action = log.action.clone();
      log.differs = true;
      log.differences.push((action, field, expected.clone(), actual.clone()));
    }
    true
  }
}

#[derive(Default)]
struct SplitSendDriver {
  scene: Option<Scene>,
  log: Rc<RefCell<Log>>,
}

fn picked(step: &dyn StepView) -> Result<Name> {
  let value = step.nondet_pick("name").ok_or_else(|| io::Error::other("missing nondet pick `name`"))?;
  let picked = String::deserialize(value.clone())?;
  let known = SENDERS.into_iter().find(|name| *name == picked);
  known.ok_or_else(|| io::Error::other(format!("unknown sender `{picked}`")).into())
}

impl SplitSendDriver {
  fn scene(&mut self) -> &mut Scene {
    self.scene.as_mut().expect("a walk begins with a scene")
  }

  fn begin(&mut self) -> Result<&mut Scene> {
    // The threads of the walk before end first.
    self.scene = None;
    Ok(self.scene.insert(Scene::new()?))
  }

  /// Begins with an actor that handles the message of `s1`.
  fn begin_busy(&mut self) -> Result<&mut Scene> {
    let scene = self.begin()?;
    scene.send("s1")?;
    scene.dispatch("s1")?;
    scene.start_run()?;
    Ok(scene)
  }

  fn send(&mut self, name: Name) -> Result<()> {
    let scene = self.scene();
    scene.send(name)?;
    let desk = scene.floor.desk();
    let met_a_run = desk.handling && desk.phases.get(name) == Some(&RETURNED);
    drop(desk);
    self.log.borrow_mut().sends_to_a_busy_actor += usize::from(met_a_run);
    Ok(())
  }

  fn dispatch(&mut self, name: Name) -> Result<()> {
    let scene = self.scene();
    let is_late = scene.floor.desk().taken.contains(&name);
    scene.dispatch(name)?;
    self.log.borrow_mut().late_dispatches += usize::from(is_late);
    Ok(())
  }
}

impl ReplayDriver for SplitSendDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    {
      let mut log = self.log.borrow_mut();
      log.actions.insert(action.into());
      log.action = action.into();
      log.differs &= !action.starts_with("init");
      if log.differs {
        // The kernel cannot follow the rest of a walk that it has left.
        return Ok(());
      }
    }
    match action {
      | "init" | "initIdle" => self.begin().map(|_| ()),
      | "initBusy" => self.begin_busy().map(|_| ()),
      | "initBusyWithOneQueued" => self.begin_busy()?.send("s2"),
      | "initSecondDispatched" => {
        let scene = self.begin()?;
        scene.send("s1")?;
        scene.send("s2")?;
        scene.dispatch("s2")
      },
      | "send" => self.send(picked(step)?),
      | "mutantIdleActorIsLeftAlone" => self.send("s1"),
      | "mutantBusyActorHoldsTheSender" => self.send("s2"),
      | "dispatch" => self.dispatch(picked(step)?),
      | "mutantHeldSenderHandsOutASecondRun" => self.dispatch("s1"),
      | "startRun" | "mutantPushWaitsForTheDispatch" => self.scene().start_run(),
      | "endRun" | "mutantRunForgetsTheRest" => self.scene().end_run(),
      | other => Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SplitSendDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<SplitSendDriver> for Observed {
  fn from_driver(driver: &SplitSendDriver) -> Result<Self> {
    let desk = driver.scene.as_ref().expect("a walk begins with a scene").floor.desk();
    Ok(Self {
      senders: listed(desk.phases.iter().map(|(name, phase)| format!("{name} {phase}"))),
      submitted: desk.submitted.to_string(),
      handling: desk.handling.to_string(),
      taken: listed(desk.taken.iter().map(ToString::to_string)),
      log: Some(Rc::clone(&driver.log)),
    })
  }
}

/// Plays walks of `main` from `init` by `step` on the kernel.
fn replay(main: &str, init: &str, step: &str, samples: usize, steps: usize) -> Log {
  let driver = SplitSendDriver::default();
  let log = Rc::clone(&driver.log);
  let config = Config {
    test_name: format!("mailbox_split_send {step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(main.into()),
      init: Some(init.into()),
      step: Some(step.into()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: SEED.into(),
    },
  };
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  Rc::into_inner(log).expect("the replay has ended").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_split_send_matches_quint_spec() {
  let log = replay("mailbox_split_send", "init", "stepOnThreads", 30, 12);
  assert_eq!(log.differences, Vec::<Difference>::new());
  let actions = ["init", "send", "dispatch", "startRun", "endRun"];
  assert_eq!(log.actions, actions.map(String::from).into(), "the walks take every action");
  assert!(log.sends_to_a_busy_actor > 0, "a send overlaps with a run");
  assert!(log.late_dispatches > 0, "a run takes the message of a held sender");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_split_send_rejects_each_mutant() {
  for (init, step, field, model, kernel) in [
    ("initIdle", "mutantIdleActorIsLeftAlone", "senders", "s1 Returned", "s1 Held"),
    ("initBusy", "mutantBusyActorHoldsTheSender", "senders", "s1 Returned, s2 Held", "s1 Returned, s2 Returned"),
    ("initBusyWithOneQueued", "mutantRunForgetsTheRest", "submitted", "0", "1"),
    ("initSecondDispatched", "mutantHeldSenderHandsOutASecondRun", "submitted", "2", "1"),
    ("initSecondDispatched", "mutantPushWaitsForTheDispatch", "taken", "s2", "s1"),
  ] {
    let log = replay("mailbox_split_send_mutants", init, step, 1, 1);
    let expected = (step.to_string(), field, model.to_string(), kernel.to_string());
    assert_eq!(log.differences, [expected], "{step}: the action, the field, and both values");
  }
}
