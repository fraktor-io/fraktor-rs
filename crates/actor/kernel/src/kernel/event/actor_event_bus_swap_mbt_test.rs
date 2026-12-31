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

//! Model-based tests that replay `specs/actor_event_bus_swap.qnt` traces against
//! a real [`ActorEventBus`] and its termination callback via `quint-connect`
//! (#2454).
//!
//! The two threads of the model are threads here too. One owns the bus, and
//! the other runs the closure that [`termination_callback`] makes. The pointer
//! to the subscriptions is behind the kernel's spin lock with gates around it.
//! A thread stops at each gate and tells the driver where it is, and the
//! driver lets one thread at a time go on to its next gate. No step waits for
//! time to pass.
//!
//! | model | real bus |
//! |---|---|
//! | `idle` | waits for a call |
//! | `lock` | stopped before it tries the lock |
//! | `waits` | found the lock held, and stopped before it waits for it |
//! | `inside` | stopped in the section, before the cell's part of it |
//! | `registered`, `terminated`, `unregistered` | stopped in a listener of that line |
//! | `table.pairs`, `table.watched` | [`SharedMappings::get`], read while the lock is free |
//! | actors 1, 2 and 3 | function references that [`ActorRef::compare_to`] puts in that order |
//! | `ends(s)`, `ended` | `ActorSystem::stop`, and `is_actor_terminated` |
//! | `outcome` | the answer of the call, the `has terminated` lines, and the events that handlers and dead letters got |

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::{Cell, RefCell};
use core::mem;
use core::time::Duration;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Mutex;
use std::thread;
use std::thread_local;

use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{termination_callback, ActorEventBus, Mappings, SharedMappings};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    logging::{Debug as LoggingDebug, LogEvent},
  },
  event::{EventClass, EventStream},
  message::Message,
  sync::{Arc, SpinLockFactory},
  tests::{assert_rejects_mutants_at, dilated, pick_bool, pick_i64, pick_value, run_mbt, ChannelBoundary, TraceMutant},
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/actor_event_bus_swap_impl.qnt";
const SEED: &str = "0x2379";
const SAMPLES: usize = 100;
const STEPS: usize = 40;
const BUS_NAME: &str = "ActorEventBusSwapMbt.Bus";
const ACTORS: [&str; 3] = ["actor1", "actor2", "actor3"];
/// The model's `Pairs`, each a classifier and its subscriber.
const PAIRS: [(i64, i64); 3] = [(2, 1), (3, 1), (3, 2)];

const BUS: &str = "bus";
const CALLBACK: &str = "callback";

const IDLE: &str = "idle";
const LOCK: &str = "lock";
const WAITS: &str = "waits";
const INSIDE: &str = "inside";
const REGISTERED: &str = "registered";
const TERMINATED: &str = "terminated";
const UNREGISTERED: &str = "unregistered";

/// How long a report that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SwapState {
  table: TableState,
  threads: BTreeMap<String, ThreadState>,
  ended: BTreeSet<i64>,
  outcome: Outcome,
}

type Pairs = BTreeSet<(i64, i64)>;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct TableState {
  pairs: Pairs,
  watched: BTreeSet<i64>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ThreadState {
  at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
struct Outcome {
  finished: String,
  answer: bool,
  reported: BTreeSet<i64>,
  delivered: BTreeSet<i64>,
}

enum Order {
  /// A call of the bus, or the end of a subscriber told to the callback, with
  /// the classifier and the subscriber.
  Call(String, (i64, i64)),
  /// Leaves the gate.
  Go,
}

enum Report {
  At(&'static str),
  Finished(bool),
}

/// A thread's end of the channels to the driver.
struct Side {
  orders: Receiver<Order>,
  reports: Sender<Report>,
}

thread_local! {
  /// Set on the two threads only, so the driver passes the gates.
  static SIDE: RefCell<Option<Rc<Side>>> = const { RefCell::new(None) };
  /// Set from the arrival at the lock to the section.
  static ON_ITS_WAY_IN: Cell<bool> = const { Cell::new(false) };
}

// Holds this thread at `gate` until the driver lets it go on. A driver that is
// gone opens every gate, so that the threads end.
fn stop_at(gate: &'static str) {
  if let Some(side) = SIDE.with_borrow(Option::clone) {
    drop(side.reports.send(Report::At(gate)));
    drop(side.orders.recv());
  }
}

/// The kernel's spin lock with a gate before it, one before a wait for it, and
/// one inside.
struct GatedLock(Arc<dyn RawLock>);

fn enter(section: &mut dyn FnMut()) {
  ON_ITS_WAY_IN.set(false);
  stop_at(INSIDE);
  section();
}

// SAFETY: every call goes to the spin lock, which keeps the contract. A gate
// only holds its caller up.
unsafe impl RawLock for GatedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    if !self.try_lock(section) {
      stop_at(WAITS);
      self.0.lock(&mut || enter(section));
    }
  }

  // A cell may call `lock` at once, or after a `try_lock` that failed. Either
  // way the thread stops once before it tries.
  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    if !ON_ITS_WAY_IN.replace(true) {
      stop_at(LOCK);
    }
    self.0.try_lock(&mut || enter(section))
  }
}

type Callback = Box<dyn Fn(&ActorRef) + Send>;

/// What the two threads run. Each broken version below replaces one part.
#[derive(Clone, Copy)]
struct Version {
  lock: fn(GatedLock) -> Box<dyn RawLock>,
  subscribe: fn(&mut ActorEventBus<i64>, &ActorRef, &ActorRef) -> bool,
  publish: fn(&mut ActorEventBus<i64>, i64),
  callback: fn(&Arc<SharedMappings>, &EventStream, &[ActorRef]) -> Callback,
}

const REAL: Version = Version {
  lock: |lock| Box::new(lock),
  subscribe: |bus, subscriber, to| bus.subscribe(subscriber.clone(), to.clone()),
  publish: |bus, event| bus.publish(&event),
  callback: |mappings, event_stream, _| Box::new(termination_callback(mappings, event_stream, BUS_NAME, true)),
};

#[derive(Default)]
struct Log {
  lines: Vec<String>,
  delivered: Vec<i64>,
}

struct Worker {
  orders: Sender<Order>,
  reports: Receiver<Report>,
  at: &'static str,
  call: String,
  subscriber: i64,
  /// Whether it has logged an end in this call.
  told: bool,
  /// The sections it has left since its last line or swap, and the swaps since
  /// its last line.
  sections: usize,
  swaps: usize,
}

impl Worker {
  // The thread is left behind, not joined: closing its channel of orders ends
  // it. A version that gives up panics, and its call answers `false`.
  fn spawn<C: FnMut(&str, (i64, i64)) -> bool>(start: impl FnOnce() -> C + Send + 'static) -> Self {
    let (orders, received) = mpsc::channel();
    let (sent, reports) = mpsc::channel();
    thread::spawn(move || {
      let side = Rc::new(Side { orders: received, reports: sent });
      SIDE.set(Some(Rc::clone(&side)));
      let mut carry_out = start();
      while let Ok(Order::Call(call, pair)) = side.orders.recv() {
        ON_ITS_WAY_IN.set(false);
        let answer = panic::catch_unwind(AssertUnwindSafe(|| carry_out(&call, pair))).unwrap_or(false);
        drop(side.reports.send(Report::Finished(answer)));
      }
    });
    Self { orders, reports, at: IDLE, call: String::new(), subscriber: 0, told: false, sections: 0, swaps: 0 }
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

/// What `init` picks.
#[derive(Default)]
struct Start {
  pairs: Pairs,
  /// The subscribers whose end nobody hears of.
  unheard: BTreeSet<i64>,
  /// Whether the sequence misses a number.
  blocked: bool,
  /// The pairs of the state that the bus saw last, when that is not the current
  /// one.
  older: Option<Pairs>,
  /// The subscribers that ended long ago, if they are not watched.
  gone: BTreeSet<i64>,
}

impl Start {
  fn picked(step: &dyn StepView) -> Result<Self> {
    let older = pick_value(step, "older")?;
    Ok(Self {
      pairs: pick_value(step, "pairs")?,
      unheard: pick_value(step, "unheard")?,
      blocked: pick_bool(step, "blocked")?,
      older: pick_bool(step, "stale")?.then_some(older),
      gone: pick_value(step, "gone")?,
    })
  }

  fn watched(&self) -> BTreeSet<i64> {
    self.pairs.iter().map(|(_, s)| *s).filter(|s| !self.unheard.contains(s)).collect()
  }

  /// Brings the mappings to these pairs, and answers the state that the bus saw
  /// last.
  fn set_up(&self, system: &mut ActorSystem, mappings: &SharedMappings, actors: &[ActorRef]) -> Arc<Mappings> {
    let mut seen = mappings.get();
    let mut bring_to = |pairs: &Pairs| {
      for (c, s) in PAIRS {
        let (to, subscriber) = (actor(actors, c), actor(actors, s));
        if pairs.contains(&(c, s)) {
          mappings.change(&mut seen, |seen| seen.associate(to, subscriber));
        } else {
          mappings.change(&mut seen, |seen| seen.dissociate_pair(to, subscriber));
        }
      }
      mappings.get()
    };
    let older = self.older.as_ref().map(&mut bring_to);
    if self.blocked {
      // A classifier that goes takes a number without a message.
      let [to, subscriber] = ["another", "stranger"].map(|name| system.function_ref(name, |_, _| {}));
      mappings.change(&mut mappings.get(), |seen| seen.associate(&to, &subscriber));
      mappings.change(&mut mappings.get(), |seen| seen.dissociate_classifier(&to));
    }
    bring_to(&self.pairs);
    for s in self.watched() {
      mappings.change(&mut mappings.get(), |seen| seen.watch(actor(actors, s)));
    }
    if older.is_some() {
      // Another state, also when it holds the same.
      mappings.change(&mut mappings.get(), |seen| Some((seen.clone(), ())));
    }
    older.unwrap_or_else(|| mappings.get())
  }
}

/// What the traces of a replay did.
type Reached = Rc<RefCell<BTreeSet<String>>>;

struct SwapDriver {
  version: Version,
  reached: Reached,
  system: ActorSystem,
  actors: Vec<ActorRef>,
  log: Arc<Mutex<Log>>,
  /// The spin lock behind the gates.
  raw: Arc<dyn RawLock>,
  mappings: Arc<SharedMappings>,
  threads: BTreeMap<String, Worker>,
  /// The current state when the lock was free last, and what it holds.
  current: Arc<Mappings>,
  table: TableState,
  outcome: Outcome,
}

impl SwapDriver {
  fn new(version: Version, reached: Reached) -> Self {
    Self::starting_with(version, reached, &Start::default())
  }

  fn starting_with(version: Version, reached: Reached, start: &Start) -> Self {
    let mut system = ActorSystem::new("ActorEventBusSwapMbt", Arc::new(ChannelBoundary::new()));
    let log = Arc::new(Mutex::new(Log::default()));
    let actors = new_actors(&mut system, &log);
    listen(&mut system, &actors, &log);
    let raw: Arc<dyn RawLock> = Arc::from(SpinLockFactory.new_lock());
    let mappings = Arc::new(SharedMappings::new((version.lock)(GatedLock(Arc::clone(&raw)))));
    let seen = start.set_up(&mut system, &mappings, &actors);
    for s in start.gone.difference(&start.watched()) {
      system.stop(actor(&actors, *s));
    }

    let event_stream = system.event_stream();
    let callback = (version.callback)(&mappings, &event_stream, &actors);
    let told = Worker::spawn({
      let actors = actors.clone();
      move || {
        move |_: &str, (_, s): (i64, i64)| {
          callback(actor(&actors, s));
          true
        }
      }
    });
    let bus = Worker::spawn({
      let (system, actors, mappings) = (system.downgrade(), actors.clone(), Arc::clone(&mappings));
      move || {
        let mut bus = ActorEventBus {
          system,
          event_stream,
          name: BUS_NAME.to_string(),
          debug: true,
          // An event is the number of its classifier.
          classify: Box::new({
            let actors = actors.clone();
            move |c: &i64| actor(&actors, *c).clone()
          }),
          mappings,
          seen,
          foreign_watcher: None,
        };
        move |call: &str, (c, s): (i64, i64)| match call {
          | "subscribe" => (version.subscribe)(&mut bus, actor(&actors, s), actor(&actors, c)),
          | "unsubscribe" => bus.unsubscribe(actor(&actors, s), actor(&actors, c)),
          | "unsubscribe_all" => {
            bus.unsubscribe_all(actor(&actors, s));
            true
          },
          | _ => {
            (version.publish)(&mut bus, c);
            true
          },
        }
      }
    });
    let current = mappings.get();
    let table = table_of(&current, &actors);
    Self {
      version,
      reached,
      system,
      actors,
      log,
      raw,
      mappings,
      threads: BTreeMap::from([(BUS.to_string(), bus), (CALLBACK.to_string(), told)]),
      current,
      table,
      outcome: Outcome::default(),
    }
  }

  // Lets the thread run on to its next stop.
  fn advance(&mut self, name: &str, order: Order) -> Result {
    let worker = self.threads.get_mut(name).ok_or_else(|| mismatch(format!("unknown thread {name}")))?;
    if let Order::Call(call, (_, s)) = &order {
      worker.call.clone_from(call);
      (worker.subscriber, worker.told, worker.sections, worker.swaps) = (*s, false, 0, 0);
    }
    worker.sections += usize::from(worker.at == INSIDE);
    worker.orders.send(order).map_err(|_| mismatch(format!("the thread {name} is gone")))?;
    let report = worker.reports.recv_timeout(dilated(PATIENCE));
    match report.map_err(|error| mismatch(format!("the thread {name} does not answer: {error}")))? {
      | Report::At(gate) => {
        worker.at = gate;
        worker.told |= gate == TERMINATED;
        if [REGISTERED, TERMINATED, UNREGISTERED].contains(&gate) {
          (worker.sections, worker.swaps) = (0, 0);
        }
      },
      | Report::Finished(answer) => {
        worker.at = IDLE;
        self.outcome.finished.clone_from(&worker.call);
        self.outcome.answer = answer;
      },
    }
    Ok(())
  }

  // Lets the thread out of the lock, and first into it when it is not there
  // yet.
  fn leave(&mut self, name: &str) -> Result {
    if self.threads[name].at != INSIDE {
      self.advance(name, Order::Go)?;
    }
    if self.threads[name].at != INSIDE {
      return Err(mismatch(format!("the thread {name} does not get in, it is at {}", self.threads[name].at)).into());
    }
    self.advance(name, Order::Go)
  }

  // Takes over what the step logged and delivered, and the subscriptions
  // unless a thread stands inside the lock, where it has not changed them yet.
  fn observe(&mut self, name: Option<&str>) -> Result {
    let log = mem::take(&mut *self.log.lock().unwrap());
    let ends = (1..).zip(&self.actors).flat_map(|(s, subscriber)| {
      let end = format!("actor {subscriber} has terminated, unsubscribing it from {BUS_NAME}");
      log.lines.iter().filter(move |line| **line == end).map(move |_| s)
    });
    self.outcome.reported = each_once("logged the end of", ends)?;
    self.outcome.delivered = each_once("delivered the event to", log.delivered.iter().copied())?;
    if self.raw.try_lock(&mut || {}) {
      let current = self.mappings.get();
      if !Arc::ptr_eq(&current, &self.current) {
        self.table = table_of(&current, &self.actors);
        self.current = current;
        if let Some(worker) = name.and_then(|name| self.threads.get_mut(name)) {
          worker.sections = 0;
          worker.swaps += 1;
        }
      }
    }
    Ok(())
  }

  fn remember(&self, action: &str, name: &str) {
    let (worker, outcome) = (&self.threads[name], &self.outcome);
    let mut reached = self.reached.borrow_mut();
    reached.insert(format!("{action} {name}: {}", worker.at));
    // One section reads the state and the next one swaps it.
    if worker.sections == 2 {
      reached.insert(format!("{name} lost a race"));
    }
    if !outcome.finished.is_empty() {
      reached.insert(format!("{action} ends {} with {}", outcome.finished, outcome.answer));
    }
    if !outcome.reported.is_empty() {
      reached.insert(format!("{name} logs an end"));
    }
    let [bus, callback] = [BUS, CALLBACK].map(|thread| &self.threads[thread]);
    let same_subscriber = bus.subscriber == callback.subscriber;
    if outcome.finished == "told" && !worker.told {
      let registering = bus.at == REGISTERED && same_subscriber;
      reached.insert(format!("{name} {}", if registering { "leaves an end to the bus" } else { "has nothing to log" }));
    }
    let is_leaving = callback.told && callback.at != IDLE;
    if name == BUS && bus.at == REGISTERED {
      if self.table.watched.contains(&bus.subscriber) {
        reached.insert("a registration finds its subscriber watched".to_string());
      }
      if is_leaving && same_subscriber {
        reached.insert("an actor registers between its removals".to_string());
      }
    }
    if name == CALLBACK && callback.at == TERMINATED && bus.at == LOCK && bus.call == "subscribe" && same_subscriber {
      reached.insert("callback is first with an end that the bus finds too".to_string());
    }
    for s in &outcome.delivered {
      if self.system.is_actor_terminated(actor(&self.actors, *s)) {
        reached.insert("an event becomes a dead letter".to_string());
      }
      if is_leaving && callback.subscriber == *s && callback.swaps > 0 {
        reached.insert("an event reaches an actor between its removals".to_string());
      }
    }
  }
}

fn table_of(mappings: &Mappings, actors: &[ActorRef]) -> TableState {
  let holds = |(c, s)| mappings.subscribers_of(actor(actors, c)).contains(actor(actors, s));
  TableState {
    pairs: (1..=3).flat_map(|c| (1..=3).map(move |s| (c, s))).filter(|pair| holds(*pair)).collect(),
    watched: (1..=3).filter(|s| mappings.watches(actor(actors, *s))).collect(),
  }
}

fn actor(actors: &[ActorRef], number: i64) -> &ActorRef {
  &actors[usize::try_from(number - 1).expect("an actor")]
}

fn number_of(actors: &[ActorRef], actor: &ActorRef) -> Result<i64> {
  let found = (1..).zip(actors).find(|(_, other)| *other == actor);
  Ok(found.map(|(number, _)| number).ok_or_else(|| mismatch(format!("{actor} is not an actor of the model")))?)
}

fn each_once(what: &str, subscribers: impl Iterator<Item = i64>) -> Result<BTreeSet<i64>> {
  let mut once = BTreeSet::new();
  for s in subscribers {
    if !once.insert(s) {
      return Err(mismatch(format!("one step {what} subscriber {s} twice")).into());
    }
  }
  Ok(once)
}

fn new_actors(system: &mut ActorSystem, log: &Arc<Mutex<Log>>) -> Vec<ActorRef> {
  let new_actor = |(s, name): (i64, &&str)| {
    let log = Arc::clone(log);
    system.function_ref(name, move |_, message: Message| {
      if message.is::<i64>() {
        log.lock().unwrap().delivered.push(s);
      }
    })
  };
  let actors: Vec<ActorRef> = (1..).zip(&ACTORS).map(new_actor).collect();
  assert!(actors.is_sorted_by(|one, other| one.compare_to(other).is_lt()), "the order of the numbers");
  actors
}

// Records the lines of the bus and the events for subscribers that have ended,
// and stops the thread that logs at each line.
fn listen(system: &mut ActorSystem, actors: &[ActorRef], log: &Arc<Mutex<Log>>) {
  let lines = Arc::clone(log);
  let debug = system.function_ref("debug", move |_, message: Message| {
    let line = message.downcast_ref::<LoggingDebug>().and_then(LogEvent::message);
    if let Some(line) = line.filter(|line| line.ends_with(BUS_NAME)) {
      lines.lock().unwrap().lines.push(line.to_string());
      stop_at(match line.split(' ').next() {
        | Some("registered") => REGISTERED,
        | Some("unregistered") => UNREGISTERED,
        | _ => TERMINATED,
      });
    }
  });
  let (log, actors) = (Arc::clone(log), actors.to_vec());
  let dead_letters = system.function_ref("deadLetters", move |_, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>().filter(|letter| letter.message().is::<i64>()) {
      let s = number_of(&actors, letter.recipient()).expect("the bus tells its subscribers only");
      log.lock().unwrap().delivered.push(s);
    }
  });
  assert!(system.event_stream().subscribe(Some(debug), EventClass::of::<LoggingDebug>()));
  assert!(system.event_stream().subscribe(Some(dead_letters), EventClass::of::<DeadLetter>()));
}

impl State<SwapDriver> for SwapState {
  fn from_driver(driver: &SwapDriver) -> Result<Self> {
    let ended = |actor: &ActorRef| driver.system.is_actor_terminated(actor);
    Ok(Self {
      table: driver.table.clone(),
      threads: driver
        .threads
        .iter()
        .map(|(name, worker)| (name.clone(), ThreadState { at: worker.at.to_string() }))
        .collect(),
      ended: (1..).zip(&driver.actors).filter(|(_, actor)| ended(actor)).map(|(s, _)| s).collect(),
      outcome: driver.outcome.clone(),
    })
  }
}

impl ReplayDriver for SwapDriver {
  type State = SwapState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      *self = Self::starting_with(self.version, Rc::clone(&self.reached), &Start::picked(step)?);
      return Ok(());
    }
    self.outcome = Outcome::default();
    let s = pick_i64(step, "s")?;
    let name = match action {
      | "calls" => BUS.to_string(),
      | "tells" => CALLBACK.to_string(),
      | _ => pick_value::<String>(step, "name")?,
    };
    match action {
      | "calls" => self.advance(&name, Order::Call(pick_value(step, "call")?, pick_value(step, "pair")?))?,
      | "tells" => self.advance(&name, Order::Call("told".to_string(), (0, s)))?,
      | "ends" => self.system.stop(actor(&self.actors, s)),
      | "enters" | "findsItHeld" | "goesOn" => self.advance(&name, Order::Go)?,
      | "leaves" => self.leave(&name)?,
      | _ => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    if action == "ends" {
      return self.observe(None);
    }
    self.observe(Some(&name))?;
    self.remember(action, &name);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SwapDriver {
  type State = SwapState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_swap_mbt() {
  let reached = Reached::default();
  let driver = SwapDriver::new(REAL, Rc::clone(&reached));
  // Three times the traces of the controls: about one trace in a hundred meets
  // the rarest of the situations below.
  run_mbt("actor_event_bus_swap_mbt", SPEC, None, SEED, 3 * SAMPLES, STEPS, driver);

  // The traces are random; the replay counts only when each thread met the
  // other in every way, and each call ended in every way.
  let wanted = [
    "findsItHeld bus: waits",
    "findsItHeld callback: waits",
    "enters bus: inside",
    "enters callback: inside",
    "bus lost a race",
    "callback lost a race",
    "calls bus: lock",
    "calls ends publish with true",
    "calls ends subscribe with false",
    "calls ends unsubscribe with false",
    "calls ends unsubscribe_all with true",
    "leaves ends publish with true",
    "leaves ends subscribe with false",
    "leaves ends subscribe with true",
    "leaves ends unsubscribe with false",
    "leaves ends unsubscribe with true",
    "leaves ends unsubscribe_all with true",
    "leaves ends told with true",
    "leaves bus: registered",
    "leaves bus: terminated",
    "leaves bus: unregistered",
    "leaves callback: terminated",
    "leaves callback: unregistered",
    "goesOn bus: lock",
    "goesOn bus: unregistered",
    "goesOn callback: lock",
    "goesOn callback: unregistered",
    "goesOn ends subscribe with true",
    "goesOn ends unsubscribe with true",
    "goesOn ends unsubscribe_all with true",
    "goesOn ends told with true",
    "bus logs an end",
    "callback logs an end",
    "callback has nothing to log",
    "callback leaves an end to the bus",
    "an event becomes a dead letter",
    "an event reaches an actor between its removals",
    "a registration finds its subscriber watched",
    "an actor registers between its removals",
    "callback is first with an end that the bus finds too",
  ];
  let reached = reached.borrow();
  let missing: Vec<_> = wanted.iter().filter(|what| !reached.contains(**what)).collect();
  assert!(missing.is_empty(), "no trace did this: {missing:?}, only {reached:?}");
}

type Mutant = TraceMutant<'static, SwapState>;

fn at<'a>(state: &'a SwapState, name: &str) -> &'a str {
  &state.threads[name].at
}

fn any_thread(is_so: impl Fn(&str) -> bool) -> bool {
  [BUS, CALLBACK].into_iter().any(is_so)
}

const THE_SWAP_COMPARES: &str =
  "      else if (t.seen.address == table.address) moves(name, hasSwapped(t, ended, address), t.next)";
const A_LOST_RACE: &str = "      else moves(name, goesToTheLock(t, Read, NoTable), table),";
const A_CALL_LOOKS: &str = "    if (t.seen.address == current.address) computes(t, address) else";
const A_PAIR_GOES: &str = "    else { ...now, pairs: now.pairs.exclude(Set((first(t.left), s))) }";

// Negative controls: each mutant is a way in which the two threads could spoil
// each other's work, or in which an actor does not leave step by step. The real
// bus leaves its traces at the named step, by the named difference.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_swap_mbt_rejects_each_mutant() {
  assert_rejects_mutants_at(
    "actor_event_bus_swap_mbt",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // A thread that finds the lock held gives up, as before #2454.
      (
        Mutant {
          name: "a-held-lock-refuses",
          from: "    moves(name, { thread: { ...threads.get(name), at: Waits }, outcome: Nothing }, table),",
          to: "    moves(name, finishes({ ...threads.get(name), answer: false }), table),",
          differs: |model, rust| any_thread(|name| at(model, name) == IDLE && at(rust, name) == WAITS),
        },
        "findsItHeld",
      ),
      // A swap puts its state over one that it has not seen. The subscription
      // and the watch that it carries are then in the table at once.
      (
        Mutant {
          name: "a-subscription-does-not-compare",
          from: THE_SWAP_COMPARES,
          to: "      else if (t.change == Associate or t.seen.address == table.address)\n        moves(name, \
               hasSwapped(t, ended, address), t.next)",
          differs: |model, rust| model.table.pairs != rust.table.pairs,
        },
        "leaves",
      ),
      (
        Mutant {
          name: "a-watch-does-not-compare",
          from: THE_SWAP_COMPARES,
          to: "      else if (t.change == Watch or t.seen.address == table.address)\n        moves(name, \
               hasSwapped(t, ended, address), t.next)",
          differs: |model, rust| model.table.watched != rust.table.watched,
        },
        "leaves",
      ),
      (
        Mutant {
          name: "an-end-does-not-compare",
          from: THE_SWAP_COMPARES,
          to: "      else if (t.change == End or t.seen.address == table.address)\n        moves(name, \
               hasSwapped(t, ended, address), t.next)",
          differs: |model, rust| any_thread(|name| at(model, name) == TERMINATED && at(rust, name) == LOCK),
        },
        "leaves",
      ),
      // A subscriber that has ended before stays.
      (
        Mutant {
          name: "nobody-asks",
          from: "      if (gone.contains(t.subscriber)) computes({ ...now, change: End }, address)",
          to: "      if (t.subscriber == NoOne) computes({ ...now, change: End }, address)",
          differs: |model, rust| at(model, BUS) == IDLE && at(rust, BUS) == LOCK,
        },
        "leaves",
      ),
      // The end can be told before the registration is logged.
      (
        Mutant {
          name: "watched-before-the-line",
          from: "      { ...now, pairs: now.pairs.union(Set((t.classifier, s))),",
          to: "      { ...now, watched: now.watched.union(Set(s)), pairs: now.pairs.union(Set((t.classifier, s))),",
          differs: |model, rust| model.table.watched != rust.table.watched,
        },
        "leaves",
      ),
      // A listener that fails at the line of a removal finds the watch gone.
      (
        Mutant {
          name: "unwatched-before-the-line",
          from: A_PAIR_GOES,
          to: "    else { ...now, pairs: now.pairs.exclude(Set((first(t.left), s))), watched: \
               now.watched.exclude(Set(s)) }",
          differs: |model, rust| model.table.watched != rust.table.watched,
        },
        "leaves",
      ),
      // An actor leaves all its classifiers in one swap.
      (
        Mutant {
          name: "all-pairs-in-one-swap",
          from: A_PAIR_GOES,
          to: "    else { ...now, pairs: now.pairs.filter(p => p._2 != s or not(t.left.contains(p._1))) }",
          differs: |model, rust| model.table.pairs.len() < rust.table.pairs.len(),
        },
        "leaves",
      ),
      // The callback ends a watch after the line of a removal, also a new one.
      (
        Mutant {
          name: "the-callback-ends-a-watch",
          from: "    else if (t.call != Told) refreshes({ ...t, change: Unwatch }, current, address)",
          to: "    else if (t.call != Publish) refreshes({ ...t, change: Unwatch }, current, address)",
          differs: |model, rust| at(model, CALLBACK) == LOCK && at(rust, CALLBACK) != LOCK,
        },
        "goesOn",
      ),
      // The callback logs an end that it has not carried out.
      (
        Mutant {
          name: "a-lost-race-is-logged",
          from: A_LOST_RACE,
          to: "      else moves(name, { ...goesToTheLock(t, Read, NoTable), outcome: { ...Nothing,\n        reported: \
               if (t.change == End) Set(t.subscriber) else Set() } }, table),",
          differs: |model, rust| !model.outcome.reported.is_empty() && rust.outcome.reported.is_empty(),
        },
        "leaves",
      ),
      // A thread that lost the race answers as if it had won.
      (
        Mutant {
          name: "a-lost-race-answers",
          from: A_LOST_RACE,
          to: "      else moves(name, finishes({ ...t, answer: true }), table),",
          differs: |model, rust| any_thread(|name| at(model, name) == IDLE && at(rust, name) == LOCK),
        },
        "leaves",
      ),
      // An event goes to the subscribers that the bus saw last.
      (
        Mutant {
          name: "publish-does-not-look",
          from: A_CALL_LOOKS,
          to: "    if (t.call == Publish or t.seen.address == current.address) computes(t, address) else",
          differs: |model, rust| model.outcome.finished == "publish" && at(rust, BUS) == LOCK,
        },
        "calls",
      ),
      // Every publish takes the lock.
      (
        Mutant {
          name: "publish-always-reads",
          from: A_CALL_LOOKS,
          to: "    if (t.call != Publish and t.seen.address == current.address) computes(t, address) else",
          differs: |model, rust| at(model, BUS) == LOCK && rust.outcome.finished == "publish",
        },
        "calls",
      ),
    ],
    || SwapDriver::new(REAL, Reached::default()),
  );
}

#[cfg(test)]
mod broken_versions_mbt_test;
