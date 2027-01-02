// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! In which order a router hands on what it has (#4224): the messages that it holds until its start and the
//! system messages that their sends leave (`RepointableActorRef.scala:224-250`), and the first question and the
//! deadline of a tail-chopping delivery (`TailChopping.scala:83-113`).
//!
//! The walks of `router_hand_over_order_boundary.qnt` run on a pool router below the real `/user`, whose resizer
//! sends to the router again, and on a real delivery with a scheduler that notes what it books.

use alloc::{boxed::Box, format, sync::Arc as StdArc, vec::Vec};
use core::{result, time::Duration};
use std::{
  io,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
  },
};

use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};
use fraktor_testkit_itf::replay::{ReplayDriver, ReplayMode, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::pooled_ticket_test::{executor_set_up, Counter, HeldPool};
use super::Executor;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    scheduler::{Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, SchedulerSetup},
    supervision::ActorError,
    Props,
  },
  dispatch::{Dispatchers, SystemMessage, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
  routing::{
    router_config::{PoolKind, RouterConfig},
    tail_chopping::TailChoppingRoutees,
    CustomRoutee, Resizer, Routee,
  },
  sync::Arc,
  tests::{assert_rejects_cached_mutants, assert_rejects_mutants, replay_mbt_in, ChannelBoundary, StdLockFactory},
  tests::{run_mbt, TraceMutant},
};

const SPEC: &str = "../../crates/actor/kernel/specs/boundary/router_hand_over_order_boundary.qnt";
const MAIN: Option<&str> = Some("router_hand_over_order_boundary");
const BOUNDS: (&str, usize, usize) = ("0x4224", 50, 8);

/// No other deadline of a system is this long.
const WITHIN: Duration = Duration::from_millis(4_224);
const INTERVAL: Duration = Duration::from_millis(100);

/// Whether the send of a message sends a system message to the router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Load {
  Quiet,
  Waking,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Event {
  /// A held message is routed.
  Routed,
  /// The head has run its system message.
  HeadRuns,
  /// The dispatcher gets the first question.
  Asked,
  /// The scheduler gets the deadline.
  Booked,
}

type Log = Arc<Mutex<Vec<Event>>>;

/// The resizer of the router, which is asked for each message when it is routed. It sends a system message to the
/// router for each waking one.
#[derive(Clone)]
struct Order {
  log: Log,
  pool: HeldPool,
  loads: Arc<Mutex<Vec<Load>>>,
  router: Arc<Mutex<Option<ActorRef>>>,
  /// How many system messages the head has still to run.
  waiting: Arc<AtomicUsize>,
}

impl Order {
  fn note(&self, event: Event) {
    self.log.lock().unwrap().push(event);
  }

  /// Runs every ticket that the pool has, and notes the system messages that the head ran there.
  fn let_the_pool_run(&self) {
    while self.pool.run_next() {}
    let router = self.router.lock().unwrap().clone();
    let has_run = router.is_some_and(|router| {
      router.routed_endpoint().is_some_and(|routed| !routed.head_mailbox().has_system_messages())
    });
    if has_run {
      for _ in 0..self.waiting.swap(0, Ordering::SeqCst) {
        self.note(Event::HeadRuns);
      }
    }
  }
}

impl Resizer for Order {
  fn is_time_for_resize(&self, message_counter: u64) -> result::Result<bool, ActorError> {
    let Some(index) = message_counter.checked_sub(1).and_then(|index| usize::try_from(index).ok()) else {
      return Ok(false);
    };
    self.let_the_pool_run();
    self.note(Event::Routed);
    let load = self.loads.lock().unwrap().get(index).copied();
    if load == Some(Load::Waking) {
      let router = self.router.lock().unwrap().clone().expect("the router is attached");
      self.waiting.fetch_add(1, Ordering::SeqCst);
      assert!(router.send_system_message(SystemMessage::Resume { cause: None }).is_ok(), "a local router");
    }
    Ok(false)
  }

  fn resize(&self, _current_routees: &[Routee]) -> result::Result<i32, ActorError> {
    Ok(0)
  }
}

/// A scheduler that books nothing. It notes the deadlines of the deliveries.
struct NotingScheduler(Log);

impl NotingScheduler {
  fn note(&self, delay: Duration) -> StdArc<dyn Cancellable> {
    if delay == WITHIN {
      self.0.lock().unwrap().push(Event::Booked);
    }
    StdArc::new(Booking)
  }
}

impl Scheduler for NotingScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    _task: StdArc<dyn SchedulerTask>,
    _executor: StdArc<dyn TaskExecutor>,
  ) -> result::Result<StdArc<dyn Cancellable>, ScheduleError> {
    Ok(self.note(delay))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    delay: Duration,
    _task: StdArc<dyn SchedulerTask>,
    _executor: StdArc<dyn TaskExecutor>,
  ) -> result::Result<StdArc<dyn Cancellable>, ScheduleError> {
    Ok(self.note(delay))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    interval: Duration,
    _task: StdArc<dyn SchedulerTask>,
    _executor: StdArc<dyn TaskExecutor>,
  ) -> result::Result<StdArc<dyn Cancellable>, ScheduleError> {
    Ok(self.note(interval))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

struct Booking;

impl Cancellable for Booking {
  fn cancel(&self) -> bool {
    true
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

/// The dispatcher of a tail-chopping router. It notes the first question and runs none.
struct Asking {
  log: Log,
  refuses: bool,
}

impl TaskExecutor for Asking {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> result::Result<(), ExecutionFailure> {
    self.log.lock().unwrap().push(Event::Asked);
    if self.refuses {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {}
}

/// A router below a `/user` that has still to start it, and a system for the deliveries.
struct Scene {
  order: Order,
  executor: Arc<Executor>,
  deliveries: ActorSystem,
  is_started: bool,
}

impl Scene {
  fn new() -> Self {
    let order = Order {
      log: Log::default(),
      pool: HeldPool::default(),
      loads: Arc::default(),
      router: Arc::default(),
      waiting: Arc::default(),
    };
    let dispatchers = Dispatchers::with_defaults().with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::new(order.pool.clone()),
      Throughput::new(5),
    );
    let setup = ActorSystemSetup::empty().with_setup(dispatchers);
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = executor_set_up(None, "HandOverOrder", &boundary, setup, Arc::new(StdLockFactory));
    order.let_the_pool_run();
    let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(order.clone());
    let router = Props::new(|| Counter(Arc::default())).with_router(pool);
    *order.router.lock().unwrap() = Some(executor.try_attach_user(router, Some("router")).expect("a free name"));

    let log = Arc::clone(&order.log);
    let scheduler =
      SchedulerSetup::new(move |_, _, _| StdArc::new(NotingScheduler(Arc::clone(&log))) as StdArc<dyn Scheduler>);
    let setup = ActorSystemSetup::empty().with_setup(scheduler);
    let deliveries = ActorSystem::with_setup("HandOverOrderDeliveries", Arc::new(ChannelBoundary::new()), setup);
    Self { order, executor, deliveries, is_started: false }
  }

  fn router(&self) -> ActorRef {
    self.order.router.lock().unwrap().clone().expect("the router is attached")
  }

  fn hold(&self, load: Load) {
    self.order.loads.lock().unwrap().push(load);
    let router = self.router();
    router.tell("held", router.no_sender());
  }

  fn start(&mut self) {
    assert!(self.order.pool.run_next(), "`/user` starts the router");
    self.order.let_the_pool_run();
    self.is_started = true;
  }

  fn ask(&self, refuses: bool) {
    let context = Arc::new(Asking { log: Arc::clone(&self.order.log), refuses });
    let routees = TailChoppingRoutees::new(&[Routee::NoRoutee], WITHIN, INTERVAL, Some(context));
    let nobody = self.deliveries.dead_letters();
    routees.send_with_dead_letters(Message::new("question"), nobody.clone(), &nobody);
  }

  fn log(&self) -> Vec<Event> {
    self.order.log.lock().unwrap().clone()
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.order.router.lock().unwrap().take();
    self.executor.force_release();
  }
}

/// `replaceWith` empties `sysmsgQueue` behind every single message that it sends on, so the head runs what the first
/// send left before the second message goes (`RepointableActorRef.scala:242-246`).
#[test]
fn a_system_message_of_a_held_send_runs_ahead_of_the_next_held_message() {
  let mut scene = Scene::new();
  scene.hold(Load::Waking);
  scene.hold(Load::Quiet);
  scene.start();
  assert_eq!(scene.log(), [Event::Routed, Event::HeadRuns, Event::Routed]);
}

/// `scheduleWithFixedDelay(Duration.Zero, ..)` comes ahead of `scheduleOnce(within)`, and hands the first question to the
/// dispatcher at once (`TailChopping.scala:91-104`, `LightArrayRevolverScheduler.scala:221-235`).
#[test]
fn the_first_question_goes_to_the_dispatcher_ahead_of_the_deadline() {
  let scene = Scene::new();
  scene.ask(false);
  assert_eq!(scene.log(), [Event::Asked, Event::Booked]);
}

/// A dispatcher that refuses the first question throws out of the first `schedule`, and nobody reaches the second.
#[test]
fn a_refused_first_question_books_no_deadline() {
  let scene = Scene::new();
  scene.ask(true);
  assert_eq!(scene.log(), [Event::Asked]);
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Observed {
  state: OrderState,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderState {
  seen: Seen,
  #[serde(deserialize_with = "length")]
  held: usize,
  is_started: bool,
  log: Vec<Event>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  is_waiting: bool,
}

fn length<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<usize, D::Error> {
  #[derive(Deserialize)]
  struct Any {}
  Vec::<Any>::deserialize(deserializer).map(|held| held.len())
}

#[derive(Default)]
struct OrderDriver(Option<Scene>);

impl OrderDriver {
  fn scene(&mut self) -> Result<&mut Scene> {
    self.0.as_mut().ok_or_else(|| io::Error::other("a step before init").into())
  }
}

impl State<OrderDriver> for Observed {
  fn from_driver(driver: &OrderDriver) -> Result<Self> {
    driver.observe_state()
  }
}

impl ReplayDriver for OrderDriver {
  type State = Observed;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => self.0 = Some(Scene::new()),
      | "holdQuiet" => self.scene()?.hold(Load::Quiet),
      | "holdWaking" => self.scene()?.hold(Load::Waking),
      | "start" => self.scene()?.start(),
      | "ask" => self.scene()?.ask(false),
      | "askRefused" => self.scene()?.ask(true),
      | other => return Err(io::Error::other(format!("unexpected action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Observed> {
    let scene = self.0.as_ref().ok_or_else(|| io::Error::other("a step before init"))?;
    let router = scene.router();
    let held = router.routed_endpoint().map_or(0, |routed| routed.held_count());
    let seen = Seen { is_waiting: scene.order.waiting.load(Ordering::SeqCst) > 0 };
    Ok(Observed { state: OrderState { seen, held, is_started: scene.is_started, log: scene.log() } })
  }
}

impl Driver for OrderDriver {
  type State = Observed;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

const TEST: &str = "router_hand_over_order_mbt";
const MUTANT_TEST: &str = "router_hand_over_order_rejects_each_mutant";

/// The router before #4224 handed on all held messages and then the system messages, and a delivery booked its deadline
/// first. The real router leaves the traces of both where the model has the broken order.
fn mutants() -> [TraceMutant<'static, Observed>; 2] {
  [
    TraceMutant {
      name: "start-in-one-batch",
      from: "      ...state.held.foldl(state, (s, load) => drained(routed(s, load))),",
      to: "      ...drained(state.held.foldl(state, (s, load) => routed(s, load))),",
      differs: |model, rust| model.state.log != rust.state.log && model.state.log.contains(&Event::HeadRuns),
    },
    TraceMutant {
      name: "book-first",
      from: "    state' = booked(asked(state)),",
      to: "    state' = asked(booked(state)),",
      differs: |model, rust| {
        model.state.log.ends_with(&[Event::Booked, Event::Asked])
          && rust.state.log.ends_with(&[Event::Asked, Event::Booked])
      },
    },
  ]
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_hand_over_order_mbt() {
  let (seed, samples, steps) = BOUNDS;
  run_mbt(TEST, SPEC, MAIN, seed, samples, steps, OrderDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn router_hand_over_order_mbt_rejects_each_mutant() {
  assert_rejects_mutants(MUTANT_TEST, SPEC, MAIN, BOUNDS, &mutants(), OrderDriver::default);
}

#[test]
fn router_hand_over_order_follows_the_cached_walks() {
  let replayed = replay_mbt_in(ReplayMode::Cache, TEST, SPEC, MAIN, BOUNDS, OrderDriver::default());
  replayed.unwrap_or_else(|error| panic!("the router follows the model: {error:#}"));
}

#[test]
fn router_hand_over_order_rejects_each_cached_mutant() {
  assert_rejects_cached_mutants(MUTANT_TEST, SPEC, MAIN, BOUNDS, &mutants(), OrderDriver::default);
}
