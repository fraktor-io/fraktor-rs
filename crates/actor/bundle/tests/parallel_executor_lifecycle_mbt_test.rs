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

//! Replays the end of a system whose actors run in parallel on real systems (#1224, #2209). A fork-join pool
//! of the standard library runs their default dispatcher.
//!
//! - `../kernel/specs/interface/parallel_executor_lifecycle_contract.qnt`: two actors of that dispatcher, the
//!   end of the system, and its termination callbacks.
//! - `../kernel/specs/impl/parallel_executor_lifecycle_impl.qnt`: an actor of that dispatcher and a thread
//!   outside the system tell two actors of the calling-thread dispatcher something.
//!
//! An actor stays inside `receive` until the replay gives its thread an order, and a callback stays until the
//! replay lets it go. A step ends when every thread waits for its next order or for the lock of an actor, and
//! the end of the system waits for one of them or is complete. Every compared value is read from there.

mod support {
  mod replay_trail;
  mod replay_walks;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
  pub(super) use replay_walks::walks;
}

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::panic;
use std::rc::Rc;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::run_test;
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::de::DeserializeOwned;
use serde::Deserialize;

use support::{differences_after, walks, Compared, Differences, Fields, Trail};

type Model = (&'static str, &'static str, &'static str);

const CONTRACT: Model = (
  "../kernel/specs/interface/parallel_executor_lifecycle_contract.qnt",
  "parallel_executor_lifecycle_contract",
  "0x1224",
);
const MECHANISM: Model =
  ("../kernel/specs/impl/parallel_executor_lifecycle_impl.qnt", "parallel_executor_lifecycle_impl", "0x2179");

const CALLING_THREAD: &str = "calling-thread-of-the-lifecycle";
/// How long a step may take. A system that follows the models needs far less.
const LIMIT: Duration = Duration::from_secs(5);

thread_local! {
  /// By which name the models know the thread that runs an actor.
  static THREAD: Cell<Option<&'static str>> = const { Cell::new(None) };
}

/// Lets the failure of an actor through, so that nobody catches it.
struct PassThroughCatcher;

impl FailureCatcher for PassThroughCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

/// What a thread does next.
enum Order {
  Tell(&'static str),
  Return,
  Fail,
}

#[derive(Default)]
enum Place {
  /// It runs no actor and gets no order.
  #[default]
  Away,
  Busy,
  AwaitsOrder,
  /// It tells an actor something, and the call has not returned.
  Tells(&'static str),
}

#[derive(Default)]
struct Hand {
  /// The actors that the thread is inside of, the innermost last.
  frames: Vec<&'static str>,
  place: Place,
}

/// The first message of each actor. Who sends one before the actor has started does not run it: `/user` does,
/// when it starts the actor.
struct AreYouThere;

/// What the actors and the callbacks have told so far.
#[derive(Default)]
struct Board {
  /// How many actors have answered their first message.
  there: usize,
  hands: BTreeMap<&'static str, Hand>,
  overlaps: usize,
  ran: Vec<usize>,
  returned: usize,
  /// How many callbacks may return.
  released: usize,
}

impl Board {
  fn hand(&mut self, thread: &str) -> &mut Hand {
    self.hands.get_mut(thread).expect("a thread of the model")
  }

  fn is_inside(&self, thread: &str, actor: &str) -> bool {
    self.hands[thread].frames.contains(&actor)
  }

  /// Returns the actor whose lock `thread` waits for.
  fn waits_for(&self, thread: &str) -> Option<&'static str> {
    let Place::Tells(actor) = self.hands[thread].place else { return None };
    self.hands.keys().any(|other| *other != thread && self.is_inside(other, actor)).then_some(actor)
  }

  fn is_at_rest(&self) -> bool {
    let is_still = |(thread, hand): (&&str, &Hand)| match hand.place {
      | Place::Away | Place::AwaitsOrder => true,
      | Place::Busy => false,
      | Place::Tells(_) => self.waits_for(thread).is_some(),
    };
    self.released <= self.returned && self.hands.iter().all(is_still)
  }

  fn nobody_is_inside(&self) -> bool {
    self.hands.values().all(|hand| hand.frames.is_empty())
  }

  fn callback_runs(&self) -> bool {
    self.ran.len() > self.returned
  }
}

/// What the replay shares with the actors.
struct Stage {
  board: Mutex<Board>,
  changed: Condvar,
  orders: BTreeMap<&'static str, Mutex<Receiver<Order>>>,
  /// Empty once the replay is over, so that an actor does not keep itself.
  actors: Mutex<BTreeMap<&'static str, ActorRef>>,
}

impl Stage {
  /// Sends `actor` a message, whose content says nothing.
  fn tell(&self, actor: &str) {
    let actor = self.actors.lock().expect("no thread fails while it looks here")[actor].clone();
    actor.tell((), actor.no_sender());
  }

  fn board(&self) -> MutexGuard<'_, Board> {
    self.board.lock().expect("no thread fails while it writes here")
  }

  fn note(&self, change: impl FnOnce(&mut Board)) {
    change(&mut self.board());
    self.changed.notify_all();
  }

  /// Does what the replay says, until the thread leaves `receive` or the replay is over.
  fn follow_orders(&self, thread: &'static str) {
    loop {
      self.note(|board| board.hand(thread).place = Place::AwaitsOrder);
      let order = self.orders[thread].lock().expect("the thread alone waits here").recv();
      match order.unwrap_or(Order::Return) {
        | Order::Tell(actor) => {
          self.note(|board| board.hand(thread).place = Place::Tells(actor));
          self.tell(actor);
        },
        | Order::Return => return,
        | Order::Fail => panic::panic_any("a failure that nobody may catch"),
      }
    }
  }

  fn run_callback(&self, callback: usize) {
    self.note(|board| board.ran.push(callback));
    let mut board = self.board();
    while board.released <= board.returned {
      board = self.changed.wait(board).expect("no thread fails while it writes here");
    }
    board.returned += 1;
    drop(board);
    self.changed.notify_all();
  }
}

/// The time that a thread spends inside `receive` of an actor.
struct Frame<'a> {
  stage: &'a Stage,
  thread: &'static str,
}

impl<'a> Frame<'a> {
  fn enter(stage: &'a Stage, thread: &'static str, actor: &'static str) -> Self {
    stage.note(|board| {
      board.overlaps += usize::from(board.hands.keys().any(|thread| board.is_inside(thread, actor)));
      let hand = board.hand(thread);
      hand.place = Place::Busy;
      hand.frames.push(actor);
    });
    Self { stage, thread }
  }
}

impl Drop for Frame<'_> {
  fn drop(&mut self) {
    self.stage.note(|board| {
      let hand = board.hand(self.thread);
      hand.frames.pop();
      hand.place = if hand.frames.is_empty() && self.thread != "caller" { Place::Away } else { Place::Busy };
    });
  }
}

/// Stays inside `receive` until its thread gets the order to return.
struct Stays {
  actor: &'static str,
  /// The name of the thread that runs it, unless it runs on the thread that tells it something.
  thread: Option<&'static str>,
  stage: Arc<Stage>,
}

impl Actor for Stays {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<AreYouThere>() {
      self.stage.note(|board| board.there += 1);
      return Ok(());
    }
    if self.thread.is_some() {
      THREAD.set(self.thread);
    }
    let thread = THREAD.get().expect("a thread of the model runs the actor");
    let _frame = Frame::enter(&self.stage, thread, self.actor);
    self.stage.follow_orders(thread);
    Ok(())
  }
}

/// A system, its actors, and the threads that run them.
struct World {
  system: ActorSystem,
  stage: Arc<Stage>,
  orders: BTreeMap<&'static str, Sender<Order>>,
  caller: Option<JoinHandle<()>>,
  registered: usize,
  refused: usize,
  asked: bool,
}

impl World {
  /// Starts a system. A thread of the pool runs each of `pooled`, by the name that comes with it. Whoever
  /// tells one of `called` something runs it, for which a thread outside the system waits.
  fn new(pooled: &[(&'static str, &'static str)], called: &[&'static str]) -> Self {
    let threads = pooled.iter().map(|(_, thread)| *thread).chain((!called.is_empty()).then_some("caller"));
    let (orders, waiting): (BTreeMap<_, _>, BTreeMap<_, _>) = threads
      .map(|thread| {
        let (order, orders) = channel();
        ((thread, order), (thread, Mutex::new(orders)))
      })
      .unzip();
    let hands = orders.keys().map(|thread| (*thread, Hand::default())).collect();
    let stage = Arc::new(Stage {
      board: Mutex::new(Board { hands, ..Board::default() }),
      changed: Condvar::new(),
      orders: waiting,
      actors: Mutex::default(),
    });
    let mut system = Self::start_system();
    let mut start = |actor, thread: Option<_>, dispatcher| {
      let stage = Arc::clone(&stage);
      let props = Props::new(move || Stays { actor, thread, stage: Arc::clone(&stage) }).with_dispatcher(dispatcher);
      (actor, system.actor_of(props))
    };
    let mut actors = BTreeMap::new();
    actors.extend(pooled.iter().map(|(actor, thread)| start(actor, Some(*thread), DEFAULT_DISPATCHER_ID)));
    actors.extend(called.iter().map(|actor| start(actor, None, CALLING_THREAD)));
    actors.values().for_each(|actor| actor.tell(AreYouThere, actor.no_sender()));
    let there = actors.len();
    *stage.actors.lock().expect("nobody else is here yet") = actors;
    let caller = (!called.is_empty()).then(|| {
      let stage = Arc::clone(&stage);
      stage.note(|board| board.hand("caller").place = Place::Busy);
      thread::spawn(move || {
        THREAD.set(Some("caller"));
        stage.follow_orders("caller");
      })
    });
    let world = Self { system, stage, orders, caller, registered: 0, refused: 0, asked: false };
    world.await_that(|board| board.there == there && board.is_at_rest());
    world
  }

  /// A system whose default dispatcher has four threads, and which ends when nobody catches a failure.
  fn start_system() -> ActorSystem {
    let called = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
    let pool = Arc::new(ForkJoinExecutorFactory::new(4.try_into().expect("four threads")));
    let dispatchers = Dispatchers::new(vec![called]).with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(1));
    let setup = ActorSystemSetup::empty()
      .with_setup(FatalErrorSettings::new(false))
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers);
    let boundary = Arc::new(ChannelBoundary::new());
    ActorSystem::with_setup_and_failure_catcher("ParallelLifecycle", boundary, setup, Arc::new(PassThroughCatcher))
  }

  /// Sends the actor that `thread` runs a message.
  fn begin(&mut self, actor: &str, thread: &'static str) {
    self.stage.note(|board| board.hand(thread).place = Place::Busy);
    self.stage.tell(actor);
  }

  fn order(&mut self, thread: &'static str, order: Order) {
    self.asked |= matches!(order, Order::Fail);
    self.stage.note(|board| board.hand(thread).place = Place::Busy);
    self.orders[thread].send(order).expect("the thread waits for its order");
  }

  fn register(&mut self) {
    let (stage, callback) = (Arc::clone(&self.stage), self.registered + 1);
    if self.system.downgrade().register_on_termination(move || stage.run_callback(callback)).is_ok() {
      self.registered += 1;
    } else {
      self.refused += 1;
    }
  }

  fn terminate(&mut self) {
    self.asked = true;
    drop(self.system.terminate());
  }

  fn return_callback(&mut self) {
    self.stage.note(|board| board.released += 1);
  }

  fn has_ended(&self) -> bool {
    self.system.when_terminated().is_completed()
  }

  /// Waits until `holds`, or for as long as a step may take.
  fn await_that(&self, holds: impl Fn(&Board) -> bool) {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(LIMIT);
    let mut board = self.stage.board();
    while !holds(&board) && Instant::now() < deadline {
      let soon = Duration::from_millis(1);
      (board, _) = self.stage.changed.wait_timeout(board, soon).expect("no thread fails while it writes here");
    }
  }

  /// Waits until no thread moves any more, and the end of the system waits for somebody or is complete.
  fn await_rest(&self) {
    self.await_that(|board| {
      let end_is_held_up = !board.nobody_is_inside() || board.callback_runs();
      board.is_at_rest() && (!self.asked || end_is_held_up || self.has_ended())
    });
  }

  fn seen(&self) -> Seen {
    let board = self.stage.board();
    Seen {
      inside: board.hands.values().flat_map(|hand| &hand.frames).map(ToString::to_string).collect(),
      overlaps: board.overlaps,
      registered: self.registered,
      ran: board.ran.clone(),
      returned: board.returned,
      refused: self.refused,
      ended: self.has_ended(),
    }
  }

  fn threads(&self) -> Threads {
    let seen = self.seen();
    let board = self.stage.board();
    let frames = |hand: &Hand| hand.frames.iter().map(ToString::to_string).collect();
    let waits = |thread| board.waits_for(thread).map_or(Wait::NoWait, |actor| Wait::WaitsFor(actor.to_string()));
    Threads {
      frames: board.hands.iter().map(|(thread, hand)| (thread.to_string(), frames(hand))).collect(),
      waits: board.hands.keys().map(|thread| (thread.to_string(), waits(thread))).collect(),
      fatal: Fatal::NoFailure,
      seen,
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    self.stage.note(|board| board.released = usize::MAX);
    self.orders.clear();
    if let Some(caller) = self.caller.take() {
      caller.join().expect("the thread of the caller ends");
    }
    self.terminate();
    self.await_that(|_| self.has_ended());
    self.stage.actors.lock().expect("no thread fails while it looks here").clear();
    assert!(thread::panicking() || self.has_ended(), "the system ends once nobody holds it up");
  }
}

/// What a user sees, as `Contract` of the models names it.
#[derive(Clone, Debug, Deserialize)]
struct Seen {
  inside: BTreeSet<String>,
  overlaps: usize,
  registered: usize,
  ran: Vec<usize>,
  returned: usize,
  refused: usize,
  ended: bool,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("inside", self.inside.iter().map(String::as_str).collect::<Vec<_>>().join(" ")),
      ("overlaps", self.overlaps.to_string()),
      ("registered", self.registered.to_string()),
      ("ran", format!("{:?}", self.ran)),
      ("returned", self.returned.to_string()),
      ("refused", self.refused.to_string()),
      ("ended", self.ended.to_string()),
    ]
  }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Wait {
  NoWait,
  WaitsFor(String),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Fatal {
  NoFailure,
  Escaped,
  Handling,
  ShutdownRequested,
}

/// What the threads do to each other, and what a user sees of it.
#[derive(Clone, Debug, Deserialize)]
struct Threads {
  frames: BTreeMap<String, Vec<String>>,
  waits: BTreeMap<String, Wait>,
  fatal: Fatal,
  seen: Seen,
}

impl Fields for Threads {
  /// Nothing, while the model takes a failure from one stage to the next. The system does that in one go.
  fn fields(&self) -> Vec<(&'static str, String)> {
    if self.fatal != Fatal::NoFailure {
      return Vec::new();
    }
    let waits = self.waits.iter().filter_map(|(thread, wait)| match wait {
      | Wait::NoWait => None,
      | Wait::WaitsFor(actor) => Some(format!("{thread} for {actor}")),
    });
    let waits = waits.collect::<Vec<_>>().join(", ");
    let mut fields = vec![("frames", format!("{:?}", self.frames)), ("waits", waits)];
    fields.extend(self.seen.fields());
    fields
  }
}

/// One of the two models, with the system that it is about.
trait Replayed: Fields + DeserializeOwned + Debug + 'static {
  const MODEL: Model;
  /// Where the compared part of the state is.
  const PATH: &'static [&'static str];

  fn start() -> World;

  /// Does to the system what the step stands for. A mutant does what the rule is about that it breaks.
  fn act(world: &mut World, step: &dyn StepView);

  fn observe(world: &World) -> Self;
}

/// Returns the `actor` or the `thread` that the step has picked. A mutant has picks of its own.
fn pick(step: &dyn StepView, name: &str) -> &'static str {
  let action = step.action_taken();
  let name = if action.starts_with("mutant") { format!("{name}OfMutant") } else { name.to_string() };
  let value = step.nondet_pick(&name).unwrap_or_else(|| panic!("`{action}` picks `{name}`"));
  let picked = String::deserialize(value.clone()).expect("a name");
  let known = ["left", "right", "pool", "caller", "first", "second"];
  known.into_iter().find(|name| *name == picked).unwrap_or_else(|| panic!("the replay does not know `{picked}`"))
}

impl Replayed for Seen {
  const MODEL: Model = CONTRACT;
  const PATH: &'static [&'static str] = &["state", "seen"];

  fn start() -> World {
    World::new(&[("left", "left"), ("right", "right")], &[])
  }

  fn act(world: &mut World, step: &dyn StepView) {
    match step.action_taken() {
      | "begin" | "mutantBeginWaits" => world.begin(pick(step, "actor"), pick(step, "actor")),
      | "finish" => world.order(pick(step, "actor"), Order::Return),
      | "failFatally" | "mutantFatalFailureEndsNothing" => world.order(pick(step, "actor"), Order::Fail),
      | "terminate" | "mutantEndForgetsActor" | "mutantEndBeforeCallbacks" | "mutantFirstCallbackFirst" => {
        world.terminate();
      },
      | "register" | "mutantLateCallbackAccepted" => world.register(),
      | "returnCallback" => world.return_callback(),
      | "rest" => {},
      | other => panic!("the replay has no action `{other}`"),
    }
  }

  fn observe(world: &World) -> Self {
    world.seen()
  }
}

impl Replayed for Threads {
  const MODEL: Model = MECHANISM;
  const PATH: &'static [&'static str] = &["state"];

  fn start() -> World {
    let mut world = World::new(&[("pooled", "pool")], &["first", "second"]);
    world.register();
    world
  }

  fn act(world: &mut World, step: &dyn StepView) {
    match step.action_taken() {
      | "beginPooled" => world.begin("pooled", "pool"),
      | "tell" | "mutantReentryRuns" | "mutantLockIsIgnored" | "mutantUnrelatedRunDefers" => {
        world.order(pick(step, "thread"), Order::Tell(pick(step, "actor")));
      },
      | "finish" | "mutantWaiterSleepsOn" => world.order(pick(step, "thread"), Order::Return),
      | "terminate" | "mutantEndForgetsRun" => world.terminate(),
      | "failFatally" => world.order("pool", Order::Fail),
      | "handleFatal" | "askForFatal" | "stopForFatal" | "finishFatal" | "mutantHandlerForgetsEnd" => {},
      | "returnCallback" => world.return_callback(),
      | "rest" => {},
      | other => panic!("the replay has no action `{other}`"),
    }
  }

  fn observe(world: &World) -> Self {
    world.threads()
  }
}

struct LifecycleDriver<S> {
  world: Option<World>,
  trail: Rc<RefCell<Trail>>,
  /// Each action that the walks took, with the state that it left.
  taken: Rc<RefCell<BTreeMap<String, Vec<S>>>>,
}

impl<S: Replayed> LifecycleDriver<S> {
  fn world(&self) -> &World {
    self.world.as_ref().expect("a walk starts with `init`")
  }
}

impl<S: Replayed> ReplayDriver for LifecycleDriver<S> {
  type State = Compared<S>;

  fn config() -> ReplayConfig {
    ReplayConfig { state: S::PATH, nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      self.world = None;
      self.world = Some(S::start());
    } else {
      let world = self.world.as_mut().expect("a walk starts with `init`");
      S::act(world, step);
      world.await_rest();
    }
    let seen = S::observe(self.world());
    self.taken.borrow_mut().entry(action.to_string()).or_default().push(seen);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(Compared::observed(S::observe(self.world()), &self.trail))
  }
}

impl<S: Replayed> State<LifecycleDriver<S>> for Compared<S> {
  fn from_driver(driver: &LifecycleDriver<S>) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl<S: Replayed> Driver for LifecycleDriver<S> {
  type State = Compared<S>;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

type Taken<S> = BTreeMap<String, Vec<S>>;

/// A field that differs, with its value in the model and its value in the system.
type Found<'a> = (&'static str, &'a str, &'a str);

/// Plays walks of the action `step`. Returns where the system leaves the model, and what the walks took.
fn replay<S: Replayed>(mode: ReplayMode, step: &str, size: (usize, usize)) -> (Differences, Taken<S>) {
  let (trail, taken) = (Rc::<RefCell<Trail>>::default(), Rc::default());
  let driver = LifecycleDriver::<S> { world: None, trail: Rc::clone(&trail), taken: Rc::clone(&taken) };
  let config = walks(S::MODEL, step, size);
  match mode {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  }
  .unwrap_or_else(|error| panic!("`{step}` stopped the replay: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (differences, taken.take())
}

fn assert_ends_as_the_contract_says(mode: ReplayMode) {
  let (differences, taken) = replay::<Seen>(mode, "step", (100, 9));
  assert_eq!(differences, Differences::new(), "the system leaves the contract");
  let every_action = ["begin", "failFatally", "finish", "init", "register", "rest", "returnCallback", "terminate"];
  assert_eq!(taken.keys().collect::<Vec<_>>(), every_action, "the walks take every action");
  assert!(taken["begin"].iter().any(|seen| seen.inside.len() == 2), "both actors are inside `receive` together");
  let waits = |seen: &&Seen| seen.registered > 0 && !seen.inside.is_empty() && seen.ran.is_empty();
  assert!(taken["terminate"].iter().any(|seen| waits(&seen)), "an end waits for an actor");
  assert!(taken["failFatally"].iter().any(|seen| waits(&seen)), "a failure waits for the other actor");
  assert!(taken["register"].iter().any(|seen| seen.refused > 0), "a callback comes too late");
}

/// The system leaves the walks of a mutant, and only where the mutant itself has acted.
fn assert_only_after(mutant: &str, differences: &Differences) {
  assert!(!differences.is_empty(), "no walk leaves `{mutant}`");
  assert!(differences.iter().all(|(action, _)| action == mutant), "the walks leave `{mutant}` after: {differences:#?}");
}

/// Each mutant comes with every way in which a walk can leave it.
fn assert_rejects_each_broken_contract(mode: ReplayMode) {
  let mutants: [(&str, &[&[Found<'_>]]); 6] = [
    ("mutantBeginWaits", &[&[("inside", "left", "left right")], &[("inside", "right", "left right")]]),
    (
      "mutantEndForgetsActor",
      &[&[("ended", "true", "false")], &[("ran", "[1]", "[]")], &[("ran", "[2]", "[]")], &[("ran", "[3]", "[]")]],
    ),
    ("mutantEndBeforeCallbacks", &[&[("ended", "true", "false")]]),
    ("mutantFirstCallbackFirst", &[&[("ran", "[1]", "[2]")], &[("ran", "[1]", "[3]")]]),
    (
      "mutantLateCallbackAccepted",
      &[
        &[("refused", "0", "1"), ("registered", "1", "0")],
        &[("refused", "0", "1"), ("registered", "2", "1")],
        &[("refused", "0", "1"), ("registered", "3", "2")],
      ],
    ),
    (
      "mutantFatalFailureEndsNothing",
      &[&[("ended", "false", "true")], &[("ran", "[]", "[1]")], &[("ran", "[]", "[2]")], &[("ran", "[]", "[3]")]],
    ),
  ];
  for (mutant, possible) in mutants {
    let (differences, _) = replay::<Seen>(mode, &format!("{mutant}Step"), (60, 7));
    assert_only_after(mutant, &differences);
    let possible: Differences = possible.iter().flat_map(|found| differences_after(mutant, found)).collect();
    assert!(differences.is_subset(&possible), "{differences:#?} after `{mutant}`, not {possible:#?}");
  }
}

fn assert_threads_follow_the_model(mode: ReplayMode) {
  let (differences, taken) = replay::<Threads>(mode, "threadStep", (60, 14));
  assert_eq!(differences, Differences::new(), "the threads leave the model");
  let after_tell = |holds: fn(&Threads) -> bool| taken["tell"].iter().any(holds);
  assert!(after_tell(|threads| threads.frames["pool"].len() == 3), "the pool runs two actors inside the first");
  assert!(after_tell(|threads| threads.frames["caller"].len() == 2), "the caller runs an actor inside another");
  assert!(after_tell(|threads| matches!(threads.waits["pool"], Wait::WaitsFor(_))), "the pool waits for a lock");
  assert!(after_tell(|threads| matches!(threads.waits["caller"], Wait::WaitsFor(_))), "the caller waits for a lock");

  let (differences, taken) = replay::<Threads>(mode, "step", (100, 12));
  assert_eq!(differences, Differences::new(), "the end leaves the model");
  let waits = |threads: &Threads| !threads.seen.inside.is_empty();
  assert!(taken["terminate"].iter().any(waits), "an end waits for a thread");
  assert!(taken["finishFatal"].iter().any(waits), "the end after a failure waits for a thread");
  assert!(taken["returnCallback"].iter().all(|threads| threads.seen.ended), "the callback is the last to return");
}

/// Each mutant comes with the fields that differ in every walk that leaves it, and with one of the
/// differences.
fn assert_rejects_each_broken_mechanism(mode: ReplayMode) {
  let mutants: [(&str, &[&str], Found<'_>); 6] = [
    ("mutantReentryRuns", &["frames", "overlaps"], ("overlaps", "1", "0")),
    ("mutantLockIsIgnored", &["frames", "overlaps", "waits"], ("overlaps", "1", "0")),
    ("mutantUnrelatedRunDefers", &["frames", "inside"], ("inside", "pooled", "first pooled")),
    ("mutantWaiterSleepsOn", &["frames", "inside", "waits"], ("inside", "pooled", "first pooled")),
    ("mutantEndForgetsRun", &["ran"], ("ran", "[1]", "[]")),
    ("mutantHandlerForgetsEnd", &["ran"], ("ran", "[]", "[1]")),
  ];
  for (mutant, fields, example) in mutants {
    let (differences, _) = replay::<Threads>(mode, &format!("{mutant}Step"), (40, 9));
    assert_only_after(mutant, &differences);
    let (field, model, system) = example;
    let example = (field, model.to_string(), system.to_string());
    for (_, found) in &differences {
      let names: Vec<_> = found.iter().map(|(field, ..)| *field).collect();
      assert_eq!(names, fields, "the fields that `{mutant}` changes: {found:#?}");
    }
    let shown = differences.iter().any(|(_, found)| found.contains(&example));
    assert!(shown, "{example:?} is missing: {differences:#?}");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn parallel_system_ends_as_its_contract_says() {
  assert_ends_as_the_contract_says(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn parallel_system_rejects_each_broken_contract() {
  assert_rejects_each_broken_contract(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn threads_of_a_system_follow_the_model() {
  assert_threads_follow_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn threads_of_a_system_reject_each_broken_mechanism() {
  assert_rejects_each_broken_mechanism(mode_of_the_run());
}

#[test]
fn parallel_system_ends_as_its_contract_says_in_cached_walks() {
  assert_ends_as_the_contract_says(ReplayMode::Cache);
}

#[test]
fn parallel_system_rejects_each_broken_contract_in_cached_walks() {
  assert_rejects_each_broken_contract(ReplayMode::Cache);
}

#[test]
fn threads_of_a_system_follow_the_model_in_cached_walks() {
  assert_threads_follow_the_model(ReplayMode::Cache);
}

#[test]
fn threads_of_a_system_reject_each_broken_mechanism_in_cached_walks() {
  assert_rejects_each_broken_mechanism(ReplayMode::Cache);
}
