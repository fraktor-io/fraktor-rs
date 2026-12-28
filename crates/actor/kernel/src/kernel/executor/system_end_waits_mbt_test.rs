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

//! Replays `specs/impl/system_end_waits_impl.qnt` on a real [`ActorSystem`]
//! whose pool, signals, termination hook, and termination callback belong to
//! the replay (#2480, #2446).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet, VecDeque},
  format,
  rc::Rc,
  string::String,
  vec::Vec,
};
use core::{cell::RefCell, result, time::Duration};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use portable_atomic::{AtomicBool, Ordering};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::LoggingSettings;
use crate::kernel::actor::actor_system::coordinated_shutdown::settings::{
  CoordinatedShutdownConfig, CoordinatedShutdownSettings,
};
use crate::kernel::actor::actor_system::termination::TerminationFuture;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use crate::kernel::actor::logging::{LogLevel, LoggerSpec, LoggersSetup};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::system_guardian::{RegisterTerminationHook, TerminationHookDone};
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
  INTERNAL_DISPATCHER_ID,
};
use crate::kernel::executor::executor_value::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{
  assert_all_rejected, dilated, pick_i64, pick_value, rejected_as_named, resolve_seed, ChannelBoundary, StdLockFactory,
};

use std::io;
use std::panic::resume_unwind;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex;
use std::thread::{self, JoinHandle};
use std::thread_local;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/system_end_waits_impl.qnt";
const MAIN: &str = "system_end_waits_replay";
const SEED: &str = "0x2480";
const CALLER: i64 = 0;
const POOL: [i64; 2] = [1, 2];
const PATIENCE: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Place {
  Idle,
  InTheActor,
  InCallback,
  MakesItsSignal,
  Asleep,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "Model")]
struct Observed {
  live: i64,
  tickets: i64,
  stopped: bool,
  raised: bool,
  complete: bool,
  sleeps: bool,
  places: BTreeMap<i64, Place>,
}

#[derive(Deserialize)]
struct Model {
  s: ModelState,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  tickets: Vec<String>,
  live: i64,
  actor_stopped: bool,
  complete: bool,
  registered: bool,
  raised: bool,
  pc: BTreeMap<i64, String>,
}

impl ModelState {
  fn place(&self, c: i64) -> Place {
    match self.pc[&c].as_str() {
      | "idle" | "left" => Place::Idle,
      | "actor" => Place::InTheActor,
      | "callback" => Place::InCallback,
      | "makesSignal" => Place::MakesItsSignal,
      | "asleep" => Place::Asleep,
      | other => panic!("a step of the replay ends at `{other}`"),
    }
  }
}

impl From<Model> for Observed {
  fn from(Model { s }: Model) -> Self {
    Self {
      live: s.live,
      tickets: count(s.tickets.len()),
      stopped: s.actor_stopped,
      raised: s.raised && s.pc[&CALLER] == "asleep",
      complete: s.complete,
      sleeps: s.registered,
      places: contexts().map(|c| (c, s.place(c))).collect(),
    }
  }
}

fn contexts() -> impl Iterator<Item = i64> {
  [CALLER].into_iter().chain(POOL)
}

fn count(n: usize) -> i64 {
  i64::try_from(n).expect("a small count")
}

struct Seat {
  stops: Sender<Place>,
  answers: Receiver<()>,
}

thread_local! {
  static SEAT: RefCell<Option<Seat>> = const { RefCell::new(None) };
}

fn stop(at: Place) -> bool {
  SEAT.with_borrow(|seat| seat.as_ref().is_some_and(|seat| seat.stops.send(at).is_ok() && seat.answers.recv().is_ok()))
}

#[derive(Default)]
struct World {
  tickets: Mutex<VecDeque<Runnable>>,
  raised: AtomicBool,
  stopped: AtomicBool,
  executor: Mutex<Weak<Executor>>,
}

impl World {
  fn take_ticket(&self, index: usize) -> Option<Runnable> {
    self.tickets.lock().unwrap().remove(index)
  }
}

#[derive(Clone)]
struct Pool(Arc<World>);

impl DispatcherExecutor for Pool {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    self.0.tickets.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Pool {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

#[derive(Clone)]
struct Signal(Arc<World>);

impl WakeSignalFactory for Signal {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    stop(Place::MakesItsSignal);
    Box::new(self.clone())
  }
}

impl WakeSignal for Signal {
  fn notify(&self) {
    self.0.raised.store(true, Ordering::SeqCst);
  }

  fn wait(&self, _max: Duration) -> bool {
    stop(Place::Asleep) && self.0.raised.swap(false, Ordering::SeqCst)
  }
}

struct StoppingActor(Arc<World>);

impl Actor for StoppingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    stop(Place::InTheActor);
    Ok(())
  }

  fn post_stop(&mut self) -> result::Result<(), ActorError> {
    stop(Place::InTheActor);
    self.0.stopped.store(true, Ordering::SeqCst);
    Ok(())
  }
}

struct Context {
  calls: Sender<Runnable>,
  answers: Sender<()>,
  stops: Receiver<Place>,
  place: Place,
}

impl Context {
  fn start() -> (Self, JoinHandle<()>) {
    let (calls, inbox) = channel::<Runnable>();
    let (answers, answered) = channel();
    let (stopped, stops) = channel();
    let thread = thread::spawn(move || {
      SEAT.set(Some(Seat { stops: stopped.clone(), answers: answered }));
      for call in inbox {
        call.run();
        if stopped.send(Place::Idle).is_err() {
          return;
        }
      }
    });
    (Self { calls, answers, stops, place: Place::Idle }, thread)
  }

  fn wait(&mut self) -> Result {
    self.place = self.stops.recv_timeout(dilated(PATIENCE))?;
    Ok(())
  }

  fn call(&mut self, call: Runnable) -> Result {
    self.calls.send(call).map_err(|_| missing("thread to call"))?;
    self.wait()
  }

  fn go_on(&mut self) -> Result {
    self.answers.send(()).map_err(|_| missing("thread to answer"))?;
    self.wait()
  }
}

struct Replay {
  contexts: BTreeMap<i64, Context>,
  threads: Vec<JoinHandle<()>>,
  world: Arc<World>,
  handle: Arc<Mutex<ActorSystem>>,
  guardian: ActorRef,
  hook: ActorRef,
  end: TerminationFuture,
  outside: Rc<ActorSystem>,
  steps: Rc<RefCell<BTreeSet<String>>>,
}

impl Default for Replay {
  fn default() -> Self {
    Self::recording(Rc::default())
  }
}

fn missing(what: &str) -> io::Error {
  io::Error::other(format!("the real system has no {what}"))
}

impl Replay {
  fn recording(steps: Rc<RefCell<BTreeSet<String>>>) -> Self {
    let outside = ActorSystem::new("Outside", Arc::new(ChannelBoundary::new()));
    Self::new(Rc::new(outside), steps, true)
  }

  fn new(outside: Rc<ActorSystem>, steps: Rc<RefCell<BTreeSet<String>>>, needs_the_hook: bool) -> Self {
    let world = Arc::new(World::default());
    let shutdown =
      CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
    let signals = DispatcherPrerequisites::new(Arc::new(Signal(Arc::clone(&world))));
    let pool = Arc::new(Pool(Arc::clone(&world)));
    let setup = ActorSystemSetup::empty()
      .with_setup(signals.with_lock_factory(Arc::new(StdLockFactory)))
      .with_setup(
        Dispatchers::with_defaults()
          .with_config_if_absent(DispatcherConfig { id: INTERNAL_DISPATCHER_ID.into(), kind: DispatcherKind::Manual })
          .with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)),
      )
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(LoggersSetup::defaults().with_loggers(Vec::from([LoggerSpec::standard_out_logger()])))
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
      .with_setup(CoordinatedShutdownSettings::try_from(shutdown).expect("valid settings"));
    let mut system = ActorSystem::with_setup("SystemEndWaits", Arc::new(ChannelBoundary::new()), setup);
    let guardian = system.system_guardian();
    let system_children = system.executor_for_test().system_children.installed_children();
    for child in system_children {
      system.stop(&child);
    }
    let actor = system.actor_of(Props::new({
      let world = Arc::clone(&world);
      move || StoppingActor(Arc::clone(&world))
    }));
    let hook = outside.executor_for_test().function_ref("hook", |_, _| {});
    if needs_the_hook {
      guardian.tell(RegisterTerminationHook, hook.clone());
    }
    system.run_until_idle();
    while let Some(ticket) = world.take_ticket(0) {
      ticket.run();
      system.run_until_idle();
    }
    let executor = system.executor_for_test().self_handle.clone();
    *world.executor.lock().unwrap() = executor;
    let callback = system.register_on_termination(|| {
      stop(Place::InCallback);
    });
    assert!(callback.is_ok(), "the system takes the callback");
    actor.tell("message", actor.no_sender());
    let (seats, threads): (Vec<_>, Vec<_>) = contexts()
      .map(|c| {
        let (context, thread) = Context::start();
        ((c, context), thread)
      })
      .unzip();
    let end = system.when_terminated();
    let (contexts, handle) = (seats.into_iter().collect(), Arc::new(Mutex::new(system)));
    Self { contexts, threads, world, handle, guardian, hook, end, outside, steps }
  }

  fn context(&mut self, c: i64) -> Result<&mut Context> {
    Ok(self.contexts.get_mut(&c).ok_or_else(|| missing("such context"))?)
  }

  fn see(&self) -> Observed {
    let places: BTreeMap<i64, Place> = self.contexts.iter().map(|(c, context)| (*c, context.place)).collect();
    let executor = self.world.executor.lock().unwrap().upgrade().expect("the handle holds the system");
    Observed {
      live: count(executor.reservations.live()),
      tickets: count(self.world.tickets.lock().unwrap().len()),
      stopped: self.world.stopped.load(Ordering::SeqCst),
      raised: self.world.raised.load(Ordering::SeqCst) && places[&CALLER] == Place::Asleep,
      complete: self.end.is_completed(),
      sleeps: executor.settle_attention.has_sleepers(),
      places,
    }
  }

  fn act(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Asks" => {
        let handle = Arc::clone(&self.handle);
        self.context(CALLER)?.call(Runnable::new(move || drop(handle.lock().unwrap().terminate_and_run())))
      },
      | "Takes" => {
        let index = usize::try_from(pick_i64(step, "n")?)?;
        let ticket = self.world.take_ticket(index).ok_or_else(|| missing("such ticket"))?;
        self.context(pick_i64(step, "c")?)?.call(ticket)
      },
      | "GoesOn" => self.context(pick_i64(step, "c")?)?.go_on(),
      | "Wakes" => self.context(CALLER)?.go_on(),
      | "Posts" => {
        self.guardian.tell(TerminationHookDone, self.hook.clone());
        Ok(())
      },
      | "Rest" => Ok(()),
      | action => Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    if let Some(executor) = self.world.executor.lock().unwrap().upgrade() {
      executor.force_release();
    }
    self.world.tickets.lock().unwrap().clear();
    self.contexts.clear();
    for thread in self.threads.drain(..) {
      if let (Err(failure), false) = (thread.join(), thread::panicking()) {
        resume_unwind(failure);
      }
    }
  }
}

impl ReplayDriver for Replay {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &[], nondet: &["lastStep"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.steps.borrow_mut().insert(String::from(step.action_taken()));
    if step.action_taken() == "Init" {
      let (outside, steps) = (Rc::clone(&self.outside), Rc::clone(&self.steps));
      *self = Self::new(outside, steps, pick_value(step, "hook")?);
      return Ok(());
    }
    self.act(step)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Observed {
  fn from_driver(replay: &Replay) -> Result<Self> {
    Ok(replay.see())
  }
}

fn directed(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      test: run.into(),
      max_samples: Some(1),
      seed: SEED.into(),
    },
  }
}

fn random(max_samples: usize, max_steps: usize) -> TestRunner<RunConfig> {
  TestRunner {
    test_name: "replayStep".into(),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(MAIN.into()),
      init: Some("replayInit".into()),
      step: Some("replayStep".into()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: resolve_seed(SEED),
    },
  }
}

const STEPS: [&str; 7] = ["Asks", "GoesOn", "Init", "Posts", "Rest", "Takes", "Wakes"];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_end_waits_matches_quint_spec() {
  for run in [
    "normalEndWhileActorRunsTest",
    "normalEndAfterMessageFinishesTest",
    "hookWaitsAndReturnsTest",
    "endsBeforeSignalReadyTest",
  ] {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(directed(run)), Replay::default())
    } else {
      run_test(Replay::default(), directed(run))
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
  let steps = Rc::<RefCell<BTreeSet<String>>>::default();
  let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(random(200, 30)), Replay::recording(Rc::clone(&steps)))
  } else {
    run_test(Replay::recording(Rc::clone(&steps)), random(200, 30))
  };
  if let Err(error) = replay_result {
    panic!("{error:#}");
  }
  assert_eq!(*steps.borrow(), STEPS.map(String::from).into(), "the random traces take every step of the model");
}

fn place(state: &Observed, c: i64) -> Place {
  state.places[&c]
}

type Differs = fn(&Observed, &Observed) -> bool;

const CONTROLS: [(&str, &str, Differs); 3] = [
  ("lastIsSilentTest", "GoesOn", |model, real| !model.raised && real.raised),
  ("looksThenRegistersTest", "GoesOn", |model, real| {
    place(model, CALLER) == Place::Asleep && place(real, CALLER) == Place::Idle
  }),
  ("armsAtTheCloseTest", "Wakes", |model, real| model.complete && !real.complete),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_end_waits_rejects_each_broken_protocol() {
  assert_all_rejected(CONTROLS.map(|(run, step, differs)| {
    rejected_as_named(run, Replay::default(), Some(step), differs, |replay| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(directed(run)), replay)
      } else {
        run_test(replay, directed(run))
      }
    })
  }));
}
