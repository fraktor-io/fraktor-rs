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

//! Replays `given_execution_context_contract.qnt`: on whose stack an actor
//! runs, when the execution context that was given to the system runs its tasks
//! on the stack of their caller (#2992).
//!
//! Each caller of the model is a thread. It does what the walk says, also while
//! it is inside of an actor, where `receive` takes the orders. So a walk holds
//! one caller inside of an actor while the other one sends, and the thread that
//! has carried out an order says where it is.

use fraktor_actor_port::ExecutionFailure;
use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet},
  io, mem,
  panic::resume_unwind,
  rc::Rc,
  result,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{
      coordinated_shutdown::settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
      ActorSystem,
    },
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/given_execution_context_contract.qnt";
const SEED: &str = "0x2992";
const CALLERS: [&str; 2] = ["first", "second"];
const ACTORS: [&str; 3] = ["a", "b", "c"];
const NOBODY: &str = "nobody";
const WAIT: Duration = Duration::from_secs(10);

fn dilated_wait() -> Duration {
  TestTimeFactor::from_env().dilated(WAIT)
}

thread_local! {
  /// Where this thread takes its orders from, if it is a caller of the model.
  static SEAT: RefCell<Option<Seat>> = const { RefCell::new(None) };
  /// Whether the context throws at the next run that this thread hands to it.
  static THROWS: Cell<bool> = const { Cell::new(false) };
}

/// The given context. It runs each task on the stack of its caller.
#[derive(Default)]
struct CallersStack {
  running: AtomicUsize,
}

impl TaskExecutor for CallersStack {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> result::Result<(), ExecutionFailure> {
    if THROWS.take() {
      resume_unwind(Box::new("the context throws"));
    }
    self.running.fetch_add(1, Ordering::SeqCst);
    task();
    self.running.fetch_sub(1, Ordering::SeqCst);
    Ok(())
  }
}

enum Order {
  Tell(ActorRef),
  /// Leave the actor that the caller is inside of.
  Finish,
}

/// Where a caller is when it has carried out an order.
#[derive(Clone)]
enum Place {
  WhereItWas,
  Outside,
  Inside(&'static str),
}

struct Seat {
  /// Each order says whether the context throws at the run that follows.
  orders: Receiver<(Order, bool)>,
  places: Sender<Place>,
}

impl Seat {
  /// Carries out orders until one says to leave, or the walk is over. The
  /// caller is at `place` when a `tell` has returned.
  fn serve(&self, place: &Place) {
    while let Ok((order, throws)) = self.orders.recv() {
      THROWS.set(throws);
      let Order::Tell(actor) = order else { return };
      actor.tell(Job, actor.no_sender());
      self.report(place.clone());
    }
  }

  fn report(&self, place: Place) {
    // Nobody listens any more once the walk is over.
    self.places.send(place).unwrap_or(());
  }
}

struct Job;

/// Has an actor say that it has started.
struct Start;

type Begun = Arc<Mutex<BTreeMap<String, i64>>>;

struct Worker {
  name: &'static str,
  begun: Begun,
  started: Sender<()>,
}

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.is::<Start>() {
      self.started.send(()).expect("the scene waits for its actors");
      return Ok(());
    }
    *self.begun.lock().unwrap().entry(self.name.into()).or_default() += 1;
    SEAT.with_borrow(|seat| {
      if let Some(seat) = seat {
        seat.report(Place::Inside(self.name));
        seat.serve(&Place::WhereItWas);
      }
    });
    Ok(())
  }
}

struct Caller {
  orders: Sender<(Order, bool)>,
  places: Receiver<Place>,
  inside: String,
  thread: JoinHandle<()>,
}

impl Caller {
  fn new() -> Self {
    let (orders, taken) = mpsc::channel();
    let (reports, places) = mpsc::channel();
    let thread = thread::spawn(move || {
      SEAT.set(Some(Seat { orders: taken, places: reports }));
      SEAT.with_borrow(|seat| seat.as_ref().expect("a caller has a seat").serve(&Place::Outside));
    });
    Self { orders, places, inside: NOBODY.into(), thread }
  }

  fn carry_out(&mut self, order: Order, throws: bool) {
    self.orders.send((order, throws)).expect("the caller takes orders");
    match self.places.recv_timeout(dilated_wait()).expect("the caller has carried out its order") {
      | Place::WhereItWas => {},
      | Place::Outside => self.inside = NOBODY.into(),
      | Place::Inside(actor) => self.inside = actor.into(),
    }
  }
}

struct Scene {
  callers: BTreeMap<String, Caller>,
  actors: BTreeMap<String, ActorRef>,
  begun: Begun,
  _system: ActorSystem,
}

impl Scene {
  fn new() -> Self {
    let stack = Arc::new(CallersStack::default());
    let context = BootstrapSetup::new().with_default_execution_context(Arc::clone(&stack) as Arc<dyn TaskExecutor>);
    // An actor whose run was lost never stops, so nothing waits for the end of
    // a system that has one.
    let shutdown = CoordinatedShutdownConfig {
      close_actor_system_timeout: Duration::from_millis(1),
      run_by_shutdown_hook: false,
      run_by_actor_system_terminate: false,
      ..Default::default()
    };
    let shutdown = CoordinatedShutdownSettings::try_from(shutdown).expect("a valid configuration");
    let setup =
      ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(context).with_setup(shutdown);
    let mut system = ActorSystem::with_setup("GivenExecutionContext", Arc::new(ChannelBoundary::new()), setup);
    let begun: Begun = Arc::new(Mutex::new(ACTORS.map(|name| (name.into(), 0)).into()));
    let (started, starts) = mpsc::channel();
    let actors = ACTORS.map(|name| {
      let (counts, started) = (Arc::clone(&begun), started.clone());
      let props = Props::new(move || Worker { name, begun: Arc::clone(&counts), started: started.clone() });
      let actor = system.actor_of(props);
      actor.tell(Start, actor.no_sender());
      (name.into(), actor)
    });
    for _ in ACTORS {
      starts.recv_timeout(dilated_wait()).expect("the actor started");
    }
    // A thread of the system may still be in the first run of an actor.
    let deadline = Instant::now() + dilated_wait();
    while stack.running.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
      thread::yield_now();
    }
    assert_eq!(stack.running.load(Ordering::SeqCst), 0, "every actor is idle");
    let callers = CALLERS.map(|name| (name.into(), Caller::new()));
    Self { callers: callers.into(), actors: actors.into(), begun, _system: system }
  }
}

impl Drop for Scene {
  /// Lets the callers leave their actors before the system ends.
  fn drop(&mut self) {
    for Caller { orders, thread, .. } in mem::take(&mut self.callers).into_values() {
      drop(orders);
      if !thread::panicking() {
        thread.join().expect("the caller ends with its walk");
      }
    }
  }
}

/// Who took which action, at which actor, and the one it was inside of before.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Taken {
  action: String,
  caller: String,
  actor: String,
  was_inside: String,
}

/// Where a walk first differs, and what the model and the kernel have there.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Difference {
  taken: Taken,
  field: String,
  model: String,
  kernel: String,
}

#[derive(Debug, Default)]
struct Log {
  actions: BTreeSet<String>,
  taken: Taken,
  /// Whether the walk under way has differed.
  differs: bool,
  /// The first difference of each walk that has one.
  differences: Vec<Difference>,
}

#[derive(Debug, Deserialize)]
struct View {
  inside: BTreeMap<String, String>,
  begun: BTreeMap<String, i64>,
}

impl View {
  /// Every entry by its name in the model.
  fn entries(&self) -> BTreeMap<String, String> {
    let inside = self.inside.iter().map(|(caller, actor)| (format!("inside.{caller}"), actor.clone()));
    let begun = self.begun.iter().map(|(actor, count)| (format!("begun.{actor}"), count.to_string()));
    inside.chain(begun).collect()
  }
}

#[derive(Debug, Deserialize)]
struct Observed {
  system: View,
  /// Set in what the kernel shows, not in a state of the model.
  #[serde(skip)]
  log: Option<Rc<RefCell<Log>>>,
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
    let (model, kernel) = (model.system.entries(), kernel.system.entries());
    let changed = |field: &&String| model.get(*field) != kernel.get(*field);
    // Where a caller is says more than how many runs began, so it is named first.
    if let Some(field) = model.keys().rev().find(changed) {
      let difference = Difference {
        taken: log.taken.clone(),
        field: field.clone(),
        model: model[field].clone(),
        kernel: kernel[field].clone(),
      };
      log.differs = true;
      log.differences.push(difference);
    }
    true
  }
}

#[derive(Default)]
struct ContextDriver {
  scene: Option<Scene>,
  log: Rc<RefCell<Log>>,
}

fn pick(step: &dyn StepView, name: &str) -> Result<String> {
  let value = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("missing nondet pick `{name}`")))?;
  Ok(String::deserialize(value.clone())?)
}

impl ReplayDriver for ContextDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    let mut log = self.log.borrow_mut();
    log.actions.insert(action.into());
    if action == "init" {
      log.differs = false;
      self.scene = None;
      self.scene = Some(Scene::new());
      return Ok(());
    }
    // The model and the kernel have gone separate ways.
    if log.differs {
      return Ok(());
    }
    let scene = self.scene.as_mut().expect("a walk begins with a scene");
    let name = pick(step, "caller")?;
    let caller = scene.callers.get_mut(&name).expect("a caller of the model");
    log.taken = Taken { action: action.into(), caller: name, actor: String::new(), was_inside: caller.inside.clone() };
    let order = match action {
      | "finish" | "finishInVain" => Order::Finish,
      | "tell"
      | "tellFromInside"
      | "tellInVain"
      | "mutantTellSharesOneLoop"
      | "mutantTellFromInsideNests"
      | "mutantTellAfterAThrowWaits" => {
        log.taken.actor = pick(step, "actor")?;
        Order::Tell(scene.actors[&log.taken.actor].clone())
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    };
    caller.carry_out(order, matches!(action, "tellInVain" | "finishInVain"));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ContextDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ContextDriver> for Observed {
  fn from_driver(driver: &ContextDriver) -> Result<Self> {
    let scene = driver.scene.as_ref().expect("a walk begins with a scene");
    let inside = scene.callers.iter().map(|(name, caller)| (name.clone(), caller.inside.clone())).collect();
    let begun = scene.begun.lock().unwrap().clone();
    Ok(Self { system: View { inside, begun }, log: Some(Rc::clone(&driver.log)) })
  }
}

/// Plays walks of `main` by `step` on the kernel.
fn replay(main: &str, step: &str, samples: usize, steps: usize) -> Log {
  let driver = ContextDriver::default();
  let log = Rc::clone(&driver.log);
  let config = Config {
    test_name: format!("given_execution_context {step}"),
    gen_config: RunConfig {
      spec: SPEC.into(),
      main: Some(main.into()),
      init: Some("init".into()),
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
fn given_execution_context_matches_quint_spec() {
  let log = replay("given_execution_context", "step", 100, 10);
  assert_eq!(log.differences, []);
  let actions = ["init", "tell", "tellFromInside", "finish", "tellInVain", "finishInVain"];
  assert_eq!(log.actions, actions.map(String::from).into(), "the walks take every action");
}

/// In each broken way of handing a run over, the caller that sends is somewhere
/// else than the kernel has it: still where it was, or inside of the actor.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn given_execution_context_rejects_each_mutant() {
  for (step, action, model_goes_inside) in [
    ("stepSharedLoop", "mutantTellSharesOneLoop", false),
    ("stepNestedRun", "mutantTellFromInsideNests", true),
    ("stepStuckCaller", "mutantTellAfterAThrowWaits", false),
  ] {
    let log = replay("given_execution_context_mutants", step, 10, 6);
    let (first, rest) = log.differences.split_first().unwrap_or_else(|| panic!("no walk of {step} broke the contract"));
    for difference in [first].into_iter().chain(rest) {
      let Taken { caller, actor, was_inside, .. } = difference.taken.clone();
      let (model, kernel) = if model_goes_inside { (actor, was_inside) } else { (was_inside, actor) };
      let taken = Taken { action: action.into(), ..difference.taken.clone() };
      let expected = Difference { taken, field: format!("inside.{caller}"), model, kernel };
      assert_eq!(*difference, expected, "{step}: the action, the caller, and where the model and the kernel have it");
    }
  }
}
