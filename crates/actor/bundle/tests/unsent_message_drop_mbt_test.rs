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

//! Replays what becomes of a message on its way through a router while the code of the user fails (#4178).
//!
//! In Pekko such a failure leaves `sendMessage`, or the cell logs it, and the garbage collector gets the
//! message (`actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:145-150`). Here the message
//! goes while that failure unwinds, and its drop panics too. Every step sends through a real router, whose
//! tasks run when the driver says so. A process that two panics end ends this replay with it.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::{
  cell::RefCell,
  collections::VecDeque,
  io,
  panic::{self, AssertUnwindSafe},
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::UnstartedPushTimeout, ActorSystem},
    dead_letter::DeadLetter,
    dispatch_settings::DispatchSettings,
    logging::{Error, LogEvent, LoggerSpec, LoggersSetup, Warning},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID,
    INTERNAL_DISPATCHER_ID,
  },
  event::EventClass,
  message::Message,
  routing::{
    management::RemoveRoutee,
    router_config::{PoolKind, RouterConfig},
    CustomRoutee, Resizer, Routee,
  },
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;
use support::{differences_after, Compared, Differences, Fields, Trail};

const MODEL: &str = "unsent_message_drop_boundary";
const SPEC: &str = "../kernel/specs/boundary/unsent_message_drop_boundary.qnt";
const ROUTER: &str = "router";
const EXPECTED: &str = "the code of the user fails (expected)";

#[derive(Debug, Clone, Deserialize)]
struct Observed {
  state: Routing,
}

#[derive(Debug, Clone, Deserialize)]
struct Routing {
  seen: Seen,
  router: Phase,
  answer: Answer,
  logged: usize,
}

#[derive(Debug, Clone, Deserialize)]
struct Seen {
  process: Process,
  sent: usize,
  held: usize,
  arrived: usize,
  dead: usize,
  gone: usize,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(tag = "tag")]
enum Process {
  Runs,
  Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Phase {
  Unstarted,
  HandingOn,
  Started,
}

#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  NotAsked,
  Returned,
  Thrown,
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    let Routing { seen, router, answer, logged } = &self.state;
    vec![
      ("process", format!("{:?}", seen.process)),
      ("sent", seen.sent.to_string()),
      ("held", seen.held.to_string()),
      ("arrived", seen.arrived.to_string()),
      ("dead", seen.dead.to_string()),
      ("gone", seen.gone.to_string()),
      ("router", format!("{router:?}")),
      ("answer", format!("{answer:?}")),
      ("logged", logged.to_string()),
    ]
  }
}

/// Code of the user on the way of a message.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Place {
  Interceptor,
  Resizer,
  LogHandler,
}

/// What the messages, the actors and the code of the user of one walk share.
#[derive(Default)]
struct Scene {
  /// Where the next call fails.
  trap: Mutex<Option<Place>>,
  /// Whether the next drop of a message panics, because the code of the user has just failed.
  is_brittle: AtomicBool,
  sent: AtomicUsize,
  /// How many messages have not been dropped yet.
  alive: AtomicUsize,
  arrived: AtomicUsize,
  dead: AtomicUsize,
  gone: AtomicUsize,
  logged: AtomicUsize,
}

impl Scene {
  fn spring(&self, place: Place) {
    let is_trapped = self.trap.lock().unwrap().take_if(|trap| *trap == place).is_some();
    if is_trapped {
      self.is_brittle.store(true, Ordering::SeqCst);
      panic::resume_unwind(Box::new(EXPECTED));
    }
  }
}

fn count(counter: &AtomicUsize) {
  counter.fetch_add(1, Ordering::SeqCst);
}

/// A message, or the routee that a message for the head names.
struct Value {
  scene: Arc<Scene>,
  is_for_head: bool,
}

impl Value {
  fn new(scene: &Arc<Scene>, is_for_head: bool) -> Self {
    count(&scene.sent);
    count(&scene.alive);
    Self { scene: Arc::clone(scene), is_for_head }
  }
}

impl Drop for Value {
  fn drop(&mut self) {
    self.scene.alive.fetch_sub(1, Ordering::SeqCst);
    if self.scene.is_brittle.swap(false, Ordering::SeqCst) {
      count(&self.scene.gone);
      panic::resume_unwind(Box::new("the drop of a message panics (expected)"));
    }
    if self.is_for_head {
      count(&self.scene.arrived);
    }
  }
}

impl CustomRoutee for Value {
  fn send(&self, _message: Message, _sender: ActorRef) {}
}

struct Worker(Arc<Scene>);

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.is::<Value>(), "the routee gets nothing else");
    count(&self.0.arrived);
    Ok(())
  }
}

struct Interceptor(Arc<Scene>);

impl MessageDispatcherInterceptor for Interceptor {
  fn dispatch(&self, receiver: &ActorRef) {
    if receiver.path().name() == ROUTER {
      self.0.spring(Place::Interceptor);
    }
  }
}

/// Stops the start of the router at the first message that it held.
struct Stop {
  reached: mpsc::Sender<()>,
  released: mpsc::Receiver<()>,
}

struct StoppingResizer {
  scene: Arc<Scene>,
  stop: Arc<Mutex<Option<Stop>>>,
}

impl Resizer for StoppingResizer {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    // The counter is 0 for the initial resize.
    let stop = self.stop.lock().unwrap().take_if(|_| message_counter > 0);
    if let Some(Stop { reached, released }) = stop {
      reached.send(()).expect("the driver waits for the start");
      released.recv().expect("the driver ends the start");
    }
    self.scene.spring(Place::Resizer);
    Ok(false)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(0)
  }
}

/// An executor without threads, which keeps every task until somebody runs it.
#[derive(Clone, Default)]
struct StepExecutor {
  tasks: Arc<Mutex<VecDeque<Runnable>>>,
  /// Whether a task runs on the thread that brings it, as the end of a system needs it.
  is_released: Arc<AtomicBool>,
}

impl StepExecutor {
  fn take(&self) -> Option<Runnable> {
    self.tasks.lock().unwrap().pop_front()
  }

  fn run_all(&self) {
    while let Some(task) = self.take() {
      task.run();
    }
  }
}

impl DispatcherExecutor for StepExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.is_released.load(Ordering::SeqCst) {
      task.run();
    } else {
      self.tasks.lock().unwrap().push_back(task);
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for StepExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

/// The thread that starts the router, and what lets it go on.
struct Starting {
  thread: JoinHandle<()>,
  release: mpsc::Sender<()>,
}

struct RouterDriver {
  trail: Rc<RefCell<Trail>>,
  scene: Arc<Scene>,
  executor: StepExecutor,
  _system: ActorSystem,
  router: ActorRef,
  stop: Arc<Mutex<Option<Stop>>>,
  starting: Option<Starting>,
  phase: Phase,
  answer: Answer,
}

impl RouterDriver {
  fn new(trail: Rc<RefCell<Trail>>) -> Self {
    let (scene, executor, stop) = (Arc::new(Scene::default()), StepExecutor::default(), Arc::default());
    let mut system = Self::system(&scene, &executor);
    Self::listen(&system, &scene);
    executor.run_all();
    let worker = Props::new({
      let scene = Arc::clone(&scene);
      move || Worker(Arc::clone(&scene))
    });
    let resizer = StoppingResizer { scene: Arc::clone(&scene), stop: Arc::clone(&stop) };
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(resizer);
    let router = system.try_actor_of(worker.with_router(pool), Some(ROUTER)).expect("a free name");
    Self {
      trail,
      scene,
      executor,
      _system: system,
      router,
      stop,
      starting: None,
      phase: Phase::Unstarted,
      answer: Answer::NotAsked,
    }
  }

  fn system(scene: &Arc<Scene>, executor: &StepExecutor) -> ActorSystem {
    // The standard out logger is no actor, so the system starts without the executor.
    let mut dispatch = DispatchSettings::new();
    dispatch.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(executor.clone()), Throughput::new(5))
      .with_interceptor(DEFAULT_DISPATCHER_ID, Arc::new(Interceptor(Arc::clone(scene))));
    let setup = ActorSystemSetup::empty()
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      // Nobody hands on while a sender gives up, so the length of the wait decides nothing.
      .with_setup(UnstartedPushTimeout::new(dilated(1)))
      .with_setup(dispatch)
      .with_setup(dispatchers);
    ActorSystem::with_setup("UnsentMessageDrop", Arc::new(ChannelBoundary::new()), setup)
  }

  /// Counts the dead letters and the failed sends, and fails for a warning when the walk says so.
  fn listen(system: &ActorSystem, scene: &Arc<Scene>) {
    let scene = Arc::clone(scene);
    let listener = system.downgrade().function_ref("listener", move |_, message| {
      if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<Value>()) {
        count(&scene.dead);
      }
      let error = message.downcast_ref::<Error>().and_then(LogEvent::message);
      if error == Some("swallowing exception during message send") {
        count(&scene.logged);
      }
      if message.is::<Warning>() {
        scene.spring(Place::LogHandler);
      }
    });
    for class in [EventClass::of::<DeadLetter>(), EventClass::of::<Error>(), EventClass::of::<Warning>()] {
      assert!(system.event_stream().subscribe(Some(listener.clone()), class));
    }
  }

  /// Sends a message for a routee, or one for the head, while the code of the user at `trap` fails.
  fn send(&mut self, is_for_head: bool, trap: Option<Place>) {
    *self.scene.trap.lock().unwrap() = trap;
    let value = Value::new(&self.scene, is_for_head);
    let message =
      if is_for_head { Message::new(RemoveRoutee::new(Routee::Custom(Arc::new(value)))) } else { Message::new(value) };
    let (router, nobody) = (self.router.clone(), self.router.no_sender());
    let sent = panic::catch_unwind(AssertUnwindSafe(|| Routee::ActorRef(router).send(message, nobody)));
    self.answer = match sent {
      | Ok(()) => Answer::Returned,
      | Err(panic) => {
        assert_eq!(panic.downcast_ref::<&str>(), Some(&EXPECTED), "the sender gets the failure of the user");
        Answer::Thrown
      },
    };
    assert_eq!(*self.scene.trap.lock().unwrap(), None, "the code of the user has failed");
    // The listener of the dead letters is an actor as well, and it runs while the router still starts.
    if self.phase != Phase::Unstarted {
      self.executor.run_all();
    }
  }

  fn start(&mut self) {
    if self.scene.sent.load(Ordering::SeqCst) == 0 {
      self.executor.run_all();
      self.phase = Phase::Started;
      return;
    }
    let (reached, at_the_resizer) = mpsc::channel();
    let (release, released) = mpsc::channel();
    *self.stop.lock().unwrap() = Some(Stop { reached, released });
    let executor = self.executor.clone();
    let thread = thread::spawn(move || executor.run_all());
    at_the_resizer.recv_timeout(dilated(20_000)).expect("the start reaches the first message that was held");
    self.starting = Some(Starting { thread, release });
    self.phase = Phase::HandingOn;
  }

  fn hand_on(&mut self) {
    let Some(Starting { thread, release }) = self.starting.take() else { return };
    release.send(()).expect("the start waits at the resizer");
    thread.join().expect("the start ends");
    self.executor.run_all();
    self.phase = Phase::Started;
  }
}

impl Drop for RouterDriver {
  fn drop(&mut self) {
    self.hand_on();
    self.executor.is_released.store(true, Ordering::SeqCst);
    self.executor.run_all();
  }
}

impl ReplayDriver for RouterDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    match action {
      | "init" => *self = Self::new(Rc::clone(&self.trail)),
      | "hold" | "giveUp" | "route" => self.send(false, None),
      | "start" => self.start(),
      | "logHandlerFails" | "mutantLogHandlerEndsTheProcess" => self.send(false, Some(Place::LogHandler)),
      | "handOn" => self.hand_on(),
      | "manage" => self.send(true, None),
      | "interceptorFails" | "mutantInterceptorEndsTheProcess" | "mutantFirstMessageLeaks" => {
        self.send(true, Some(Place::Interceptor));
      },
      | "resizerFails" => self.send(false, Some(Place::Resizer)),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let read = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
    let Scene { sent, alive, arrived, dead, gone, logged, .. } = &*self.scene;
    // Two panics at once would end this process, and the replay with it.
    let seen = Seen {
      process: Process::Runs,
      sent: read(sent),
      // At rest nobody but the router keeps a message.
      held: read(alive),
      arrived: read(arrived),
      dead: read(dead),
      gone: read(gone),
    };
    let state = Routing { seen, router: self.phase, answer: self.answer, logged: read(logged) };
    Ok(Compared::observed(Observed { state }, &self.trail))
  }
}

impl State<RouterDriver> for Compared<Observed> {
  fn from_driver(driver: &RouterDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RouterDriver {
  type State = Compared<Observed>;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(step: &str, mode: ReplayMode) -> (usize, Differences) {
  let trail = Rc::default();
  let driver = RouterDriver::new(Rc::clone(&trail));
  let config = Config {
    test_name: step.to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: Some("init".to_string()),
      step: Some(step.to_string()),
      max_samples: Some(100),
      max_steps: Some(8),
      seed: "0x4178".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let outcome = trail.borrow().outcome();
  outcome
}

fn follows_model(mode: ReplayMode) {
  let (steps, differences) = replay("step", mode);
  assert!(steps > 700, "the walks went through {steps} steps");
  assert_eq!(differences, Differences::new(), "the router follows the model while the code of the user fails");
}

fn rejects_mutants(mode: ReplayMode) {
  let ended = [("process", "Ended", "Runs")];
  let (_, log_handler) = replay("mutantStepLogHandlerEndsTheProcess", mode);
  assert_eq!(log_handler, differences_after("mutantLogHandlerEndsTheProcess", &ended));
  let (_, interceptor) = replay("mutantStepInterceptorEndsTheProcess", mode);
  assert_eq!(interceptor, differences_after("mutantInterceptorEndsTheProcess", &ended));
  let (_, leaks) = replay("mutantStepFirstMessageLeaks", mode);
  assert_eq!(leaks, differences_after("mutantFirstMessageLeaks", &[("gone", "0", "1")]));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unsent_message_drop_matches_quint_spec() {
  follows_model(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn unsent_message_drop_rejects_mutants() {
  rejects_mutants(ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE"));
}

#[test]
fn unsent_message_drop_matches_cached_walks() {
  follows_model(ReplayMode::Cache);
}

#[test]
fn unsent_message_drop_rejects_cached_mutants() {
  rejects_mutants(ReplayMode::Cache);
}
