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
//! | `logs` | stopped in a listener of the `registered watch` line |
//! | `table.members`, `table.watched` | [`SharedMappings::get`], read while the lock is free |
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
use core::cell::{Cell, OnceCell, RefCell};
use core::mem;
use core::time::Duration;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Mutex;
use std::thread;
use std::thread_local;

use fraktor_actor_port::sync::{LockFactory, RawLock};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{termination_callback, ActorEventBus, DebugEvents, Mappings, SharedMappings};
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
  tests::{
    assert_all_rejected, assert_rejects_mutants_at, dilated, pick_bool, pick_i64, pick_value, rejected_as_named,
    replay_mbt, run_mbt, ChannelBoundary, TraceMutant,
  },
};

const SPEC: &str = "../../crates/actor/bundle/specs/actor_event_bus_swap.qnt";
const SEED: &str = "0x2379";
const SAMPLES: usize = 100;
const STEPS: usize = 40;
const BUS_NAME: &str = "ActorEventBusSwapMbt.Bus";
const SUBSCRIBERS: [&str; 2] = ["subscriber1", "subscriber2"];
const EVENT: i64 = 7;

const BUS: &str = "bus";
const CALLBACK: &str = "callback";

const IDLE: &str = "idle";
const LOCK: &str = "lock";
const WAITS: &str = "waits";
const INSIDE: &str = "inside";
const LOGS: &str = "logs";

/// How long a report that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SwapState {
  table: TableState,
  threads: BTreeMap<String, ThreadState>,
  ended: BTreeSet<i64>,
  outcome: Outcome,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct TableState {
  members: BTreeSet<i64>,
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
  /// A call of the bus, or the end of a subscriber told to the callback.
  Call(String, i64),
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
    side.reports.send(Report::At(gate)).ok();
    side.orders.recv().ok();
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
  publish: fn(&mut ActorEventBus<i64>, &i64),
  callback: fn(&Arc<SharedMappings>, &EventStream) -> Callback,
}

const REAL: Version = Version {
  lock: |lock| Box::new(lock),
  subscribe: |bus, subscriber, to| bus.subscribe(subscriber.clone(), to.clone()),
  publish: |bus, event| bus.publish(event),
  callback: |mappings, event_stream| Box::new(termination_callback(mappings, event_stream, BUS_NAME, true)),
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
  /// The sections it has left since its call, or since its last swap.
  sections: usize,
}

impl Worker {
  // The thread is left behind, not joined: closing its channel of orders ends
  // it. A version that gives up panics, and its call answers `false`.
  fn spawn<C: FnMut(&str, i64) -> bool>(start: impl FnOnce() -> C + Send + 'static) -> Self {
    let (orders, received) = mpsc::channel();
    let (sent, reports) = mpsc::channel();
    thread::spawn(move || {
      let side = Rc::new(Side { orders: received, reports: sent });
      SIDE.set(Some(Rc::clone(&side)));
      let mut carry_out = start();
      while let Ok(Order::Call(call, s)) = side.orders.recv() {
        ON_ITS_WAY_IN.set(false);
        let answer = panic::catch_unwind(AssertUnwindSafe(|| carry_out(&call, s))).unwrap_or(false);
        side.reports.send(Report::Finished(answer)).ok();
      }
    });
    Self { orders, reports, at: IDLE, call: String::new(), subscriber: 0, sections: 0 }
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

/// What the traces of a replay did.
type Reached = Rc<RefCell<BTreeSet<String>>>;

struct SwapDriver {
  version: Version,
  reached: Reached,
  system: ActorSystem,
  subscribers: Vec<ActorRef>,
  log: Arc<Mutex<Log>>,
  classifier: ActorRef,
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
    let nobody = BTreeSet::new();
    Self::starting_with(version, reached, (&nobody, &nobody), None, &nobody)
  }

  /// A bus with `members` and with subscriptions to another classifier, of
  /// `elsewhere`. It saw a state with the members `older` last when that is
  /// given. The subscribers `gone` have ended before.
  fn starting_with(
    version: Version,
    reached: Reached,
    (members, elsewhere): (&BTreeSet<i64>, &BTreeSet<i64>),
    older: Option<&BTreeSet<i64>>,
    gone: &BTreeSet<i64>,
  ) -> Self {
    let mut system = ActorSystem::new("ActorEventBusSwapMbt", Arc::new(ChannelBoundary::new()));
    let log = Arc::new(Mutex::new(Log::default()));
    let subscribers = new_subscribers(&mut system, &log);
    listen(&mut system, &subscribers, &log);
    let [classifier, another] = ["classifier", "another"].map(|name| system.function_ref(name, |_, _| {}));
    let raw: Arc<dyn RawLock> = Arc::from(SpinLockFactory.new_lock());
    let mappings = Arc::new(SharedMappings::new((version.lock)(GatedLock(Arc::clone(&raw)))));
    let bring_to = |to: &ActorRef, wanted: &BTreeSet<i64>| {
      let mut seen = mappings.get();
      for (s, subscriber) in (1..).zip(&subscribers) {
        if !wanted.contains(&s) {
          mappings.change(&mut seen, |seen| seen.dissociate_pair(to, subscriber));
        } else if mappings.change(&mut seen, |seen| seen.associate(to, subscriber)).is_some() {
          mappings.change(&mut seen, |seen| seen.watch(subscriber));
        }
      }
    };
    let older = older.map(|older| {
      bring_to(&classifier, older);
      mappings.get()
    });
    bring_to(&classifier, members);
    bring_to(&another, elsewhere);
    if older.is_some() {
      // Another state, also when it holds the same.
      let stranger = system.dead_letters();
      mappings.change(&mut mappings.get(), |seen| Some(seen.dissociate(&stranger)));
    }
    let current = mappings.get();
    let seen = older.unwrap_or_else(|| Arc::clone(&current));
    for (s, subscriber) in (1..).zip(&subscribers) {
      if gone.contains(&s) {
        system.stop(subscriber);
      }
    }

    let event_stream = system.event_stream();
    let callback = (version.callback)(&mappings, &event_stream);
    let told = Worker::spawn({
      let subscribers = subscribers.clone();
      move || {
        move |_: &str, s| {
          callback(subscriber(&subscribers, s));
          true
        }
      }
    });
    let bus = Worker::spawn({
      let (system, subscribers, classifier) = (system.downgrade(), subscribers.clone(), classifier.clone());
      let mappings = Arc::clone(&mappings);
      move || {
        let mut bus = ActorEventBus {
          system,
          event_stream,
          name: BUS_NAME.to_string(),
          debug: true,
          classify: Box::new({
            let classifier = classifier.clone();
            move |_: &i64| classifier.clone()
          }),
          mappings,
          seen,
        };
        move |call: &str, s| match call {
          | "subscribe" => (version.subscribe)(&mut bus, subscriber(&subscribers, s), &classifier),
          | "unsubscribe" => bus.unsubscribe(subscriber(&subscribers, s), &classifier),
          | _ => {
            (version.publish)(&mut bus, &EVENT);
            true
          },
        }
      }
    });
    let table = table_of(&current, &classifier, &subscribers);
    Self {
      version,
      reached,
      system,
      subscribers,
      log,
      classifier,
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
    if let Order::Call(call, s) = &order {
      worker.call.clone_from(call);
      (worker.subscriber, worker.sections) = (*s, 0);
    }
    worker.sections += usize::from(worker.at == INSIDE);
    worker.orders.send(order).map_err(|_| mismatch(format!("the thread {name} is gone")))?;
    let report = worker.reports.recv_timeout(dilated(PATIENCE));
    match report.map_err(|error| mismatch(format!("the thread {name} does not answer: {error}")))? {
      | Report::At(gate) => worker.at = gate,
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
    let ends = (1..).zip(&self.subscribers).flat_map(|(s, subscriber)| {
      let end = format!("actor {} has terminated, unsubscribing it from {BUS_NAME}", subscriber.path());
      log.lines.iter().filter(move |line| **line == end).map(move |_| s)
    });
    self.outcome.reported = each_once("logged the end of", ends)?;
    self.outcome.delivered = each_once("delivered the event to", log.delivered.iter().copied())?;
    if self.raw.try_lock(&mut || {}) {
      let current = self.mappings.get();
      if !Arc::ptr_eq(&current, &self.current) {
        self.table = table_of(&current, &self.classifier, &self.subscribers);
        self.current = current;
        if let Some(worker) = name.and_then(|name| self.threads.get_mut(name)) {
          worker.sections = 0;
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
    if outcome.finished == "told" && outcome.reported.is_empty() {
      let bus = &self.threads[BUS];
      let registering = bus.at == LOGS && bus.subscriber == worker.subscriber;
      reached.insert(format!("{name} {}", if registering { "leaves an end to the bus" } else { "has nothing to log" }));
    }
    if outcome.delivered.iter().any(|s| self.system.is_actor_terminated(subscriber(&self.subscribers, *s))) {
      reached.insert("an event becomes a dead letter".to_string());
    }
  }
}

fn table_of(mappings: &Mappings, classifier: &ActorRef, subscribers: &[ActorRef]) -> TableState {
  let those = |hold: &dyn Fn(&ActorRef) -> bool| {
    (1..).zip(subscribers).filter(|(_, subscriber)| hold(subscriber)).map(|(s, _)| s).collect()
  };
  TableState {
    members: those(&|subscriber| mappings.subscribers_of(classifier).contains(subscriber)),
    watched: those(&|subscriber| mappings.watches(subscriber)),
  }
}

fn subscriber(subscribers: &[ActorRef], s: i64) -> &ActorRef {
  &subscribers[usize::try_from(s - 1).expect("a subscriber")]
}

fn number_of(subscribers: &[ActorRef], actor: &ActorRef) -> Result<i64> {
  let found = (1..).zip(subscribers).find(|(_, subscriber)| *subscriber == actor);
  Ok(found.map(|(s, _)| s).ok_or_else(|| mismatch(format!("{actor} is not a subscriber of the model")))?)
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

fn new_subscribers(system: &mut ActorSystem, log: &Arc<Mutex<Log>>) -> Vec<ActorRef> {
  let subscribe = |(s, name): (i64, &&str)| {
    let log = Arc::clone(log);
    system.function_ref(name, move |_, message: Message| {
      if message.is::<i64>() {
        log.lock().unwrap().delivered.push(s);
      }
    })
  };
  (1..).zip(&SUBSCRIBERS).map(subscribe).collect()
}

// Records the lines of the bus and the events for subscribers that have ended.
// The bus logs a registration before it watches the subscriber.
fn listen(system: &mut ActorSystem, subscribers: &[ActorRef], log: &Arc<Mutex<Log>>) {
  let lines = Arc::clone(log);
  let debug = system.function_ref("debug", move |_, message: Message| {
    let line = message.downcast_ref::<LoggingDebug>().and_then(LogEvent::message);
    if let Some(line) = line.filter(|line| line.ends_with(BUS_NAME)) {
      lines.lock().unwrap().lines.push(line.to_string());
      if line.starts_with("registered watch for ") {
        stop_at(LOGS);
      }
    }
  });
  let (log, subscribers) = (Arc::clone(log), subscribers.to_vec());
  let dead_letters = system.function_ref("deadLetters", move |_, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>().filter(|letter| letter.message().is::<i64>()) {
      let s = number_of(&subscribers, letter.recipient()).expect("the bus tells its subscribers only");
      log.lock().unwrap().delivered.push(s);
    }
  });
  assert!(system.event_stream().subscribe(Some(debug), EventClass::of::<LoggingDebug>()));
  assert!(system.event_stream().subscribe(Some(dead_letters), EventClass::of::<DeadLetter>()));
}

impl State<SwapDriver> for SwapState {
  fn from_driver(driver: &SwapDriver) -> Result<Self> {
    let ended = |subscriber: &ActorRef| driver.system.is_actor_terminated(subscriber);
    Ok(Self {
      table: driver.table.clone(),
      threads: driver
        .threads
        .iter()
        .map(|(name, worker)| (name.clone(), ThreadState { at: worker.at.to_string() }))
        .collect(),
      ended: (1..).zip(&driver.subscribers).filter(|(_, s)| ended(s)).map(|(s, _)| s).collect(),
      outcome: driver.outcome.clone(),
    })
  }
}

impl Driver for SwapDriver {
  type State = SwapState;

  fn step(&mut self, step: &Step) -> Result {
    let action = step.action_taken.as_str();
    if action == "init" {
      let picked = |name| pick_value::<BTreeSet<i64>>(step, name);
      let (members, elsewhere, older) = (picked("members")?, picked("elsewhere")?, picked("older")?);
      let older = pick_bool(step, "stale")?.then_some(&older);
      let gone = picked("gone")?.difference(&members).copied().collect();
      let elsewhere = elsewhere.difference(&gone).copied().collect();
      *self = Self::starting_with(self.version, Rc::clone(&self.reached), (&members, &elsewhere), older, &gone);
      return Ok(());
    }
    self.outcome = Outcome::default();
    let s = pick_i64(step, "s")?;
    let name = match action {
      | "calls" | "watches" => BUS.to_string(),
      | "tells" => CALLBACK.to_string(),
      | _ => pick_value::<String>(step, "name")?,
    };
    match action {
      | "calls" => self.advance(&name, Order::Call(pick_value(step, "call")?, s))?,
      | "tells" => self.advance(&name, Order::Call("told".to_string(), s))?,
      | "ends" => self.system.stop(subscriber(&self.subscribers, s)),
      | "enters" | "findsItHeld" | "watches" => self.advance(&name, Order::Go)?,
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
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_swap_mbt() {
  let reached = Reached::default();
  let driver = SwapDriver::new(REAL, Rc::clone(&reached));
  run_mbt("actor_event_bus_swap_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);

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
    "leaves ends publish with true",
    "leaves ends subscribe with false",
    "leaves ends subscribe with true",
    "leaves ends unsubscribe with false",
    "leaves ends unsubscribe with true",
    "leaves ends told with true",
    "leaves bus: logs",
    "watches bus: lock",
    "watches ends subscribe with true",
    "bus logs an end",
    "callback logs an end",
    "callback has nothing to log",
    "callback leaves an end to the bus",
    "an event becomes a dead letter",
  ];
  let reached = reached.borrow();
  let missing: Vec<_> = wanted.iter().filter(|what| !reached.contains(**what)).collect();
  assert!(missing.is_empty(), "no trace did this: {missing:?}, only {reached:?}");
}

type Mutant = TraceMutant<'static, SwapState>;

fn at<'a>(state: &'a SwapState, name: &str) -> &'a str {
  &state.threads[name].at
}

// Negative controls: each mutant is a way in which the two threads could spoil
// each other's work, and the real bus leaves its traces at the named step.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_swap_mbt_rejects_each_mutant() {
  assert_rejects_mutants_at(
    "actor_event_bus_swap_mbt",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // A thread that finds the lock held gives up, as before this change.
      (
        Mutant {
          name: "a-held-lock-refuses",
          from: "    moves(name, { thread: { ...threads.get(name), at: Waits }, outcome: Nothing }, table),",
          to: "    moves(name, finishes(threads.get(name), false, Set(), Set()), table),",
          differs: |model, rust| [BUS, CALLBACK].iter().any(|name| at(model, name) == IDLE && at(rust, name) == WAITS),
        },
        "findsItHeld",
      ),
      // The swap puts its state over one that it has not seen.
      (
        Mutant {
          name: "the-swap-does-not-compare",
          from: "      else if (t.seen.address == table.address) moves(name, hasSwapped(t, ended, address), t.next)",
          to: "      else if (t.seen.address >= 0) moves(name, hasSwapped(t, ended, address), t.next)",
          differs: |model, rust| {
            let retries = |name: &&str| at(model, name) != LOCK && at(rust, name) == LOCK;
            model.table != rust.table || [BUS, CALLBACK].iter().any(retries)
          },
        },
        "leaves",
      ),
      // A subscriber that has ended before stays.
      (
        Mutant {
          name: "nobody-asks",
          from: "    else if (t.change == Watch and gone.contains(t.subscriber)) computes(",
          to: "    else if (t.change == Watch and t.subscriber == NoOne) computes(",
          differs: |model, rust| at(model, BUS) == IDLE && at(rust, BUS) == LOCK,
        },
        "leaves",
      ),
      // The end can be told before the registration is logged.
      (
        Mutant {
          name: "watched-before-the-line",
          from: "    if (t.change == Associate) { ...t.seen, address: address, members: t.seen.members.union(s) }",
          to: "    if (t.change == Associate)\n      { address: address, members: t.seen.members.union(s), watched: \
               t.seen.watched.union(s) }",
          differs: |model, rust| at(rust, BUS) == LOGS && model.table.watched != rust.table.watched,
        },
        "leaves",
      ),
      // The callback logs an end that it has not carried out.
      (
        Mutant {
          name: "a-lost-race-is-logged",
          from: "      else moves(name, goesToTheLock(t, Read, NoTable), table),",
          to: "      else moves(name, { ...goesToTheLock(t, Read, NoTable), outcome: { ...Nothing,\n        reported: \
               if (t.change == Terminate) Set(t.subscriber) else Set() } }, table),",
          differs: |model, rust| !model.outcome.reported.is_empty() && rust.outcome.reported.is_empty(),
        },
        "leaves",
      ),
      // A thread that lost the race answers as if it had won.
      (
        Mutant {
          name: "a-lost-race-answers",
          from: "      else moves(name, goesToTheLock(t, Read, NoTable), table),",
          to: "      else moves(name, finishes(t, true, Set(), Set()), table),",
          differs: |model, rust| [BUS, CALLBACK].iter().any(|name| at(model, name) == IDLE && at(rust, name) == LOCK),
        },
        "leaves",
      ),
      // An event goes to the subscribers that the bus saw last.
      (
        Mutant {
          name: "publish-does-not-look",
          from: "    if (t.seen.address == current.address) computes(t, address)",
          to: "    if (t.call == Publish or t.seen.address == current.address) computes(t, address)",
          differs: |model, rust| model.outcome.finished == "publish" && at(rust, BUS) == LOCK,
        },
        "calls",
      ),
      // Every publish takes the lock.
      (
        Mutant {
          name: "publish-always-reads",
          from: "    if (t.seen.address == current.address) computes(t, address)",
          to: "    if (t.call != Publish and t.seen.address == current.address) computes(t, address)",
          differs: |model, rust| at(model, BUS) == LOCK && rust.outcome.finished == "publish",
        },
        "calls",
      ),
    ],
    || SwapDriver::new(REAL, Reached::default()),
  );
}

/// The lock of the bus before this change: whoever finds it held panics.
struct RefusingLock(GatedLock);

// SAFETY: as for `GatedLock`. A call that finds the lock held runs nothing.
unsafe impl RawLock for RefusingLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    assert!(self.0.try_lock(section), "already borrowed: re-entrant or concurrent use");
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(section)
  }
}

/// [`termination_callback`], except that it computes the next state once: after
/// a lost race it tries again with the state that it made from the old one.
fn callback_that_computes_once(mappings: &Arc<SharedMappings>, event_stream: &EventStream) -> Callback {
  let (mappings, event_stream) = (Arc::clone(mappings), event_stream.clone());
  Box::new(move |target| {
    let first = OnceCell::new();
    let ended = mappings.change(&mut mappings.get(), |seen| first.get_or_init(|| seen.terminate(target)).clone());
    if let Some(unregisters) = ended {
      DebugEvents { publish: |event| event_stream.publish(event), name: BUS_NAME, enabled: true }
        .terminated(target, unregisters);
    }
  })
}

/// [`ActorEventBus::subscribe`], except that it does not ask whether the
/// subscriber has ended.
fn subscribe_without_asking(bus: &mut ActorEventBus<i64>, subscriber: &ActorRef, to: &ActorRef) -> bool {
  let registers = bus.mappings.change(&mut bus.seen, |seen| seen.associate(to, subscriber));
  if registers == Some(true) {
    bus.debug_events().registered(subscriber);
    bus.mappings.change(&mut bus.seen, |seen| seen.watch(subscriber));
  }
  registers.is_some()
}

/// [`ActorEventBus::subscribe`], except that the subscriber is watched before
/// its registration is logged.
fn subscribe_and_watch_at_once(bus: &mut ActorEventBus<i64>, subscriber: &ActorRef, to: &ActorRef) -> bool {
  let registers = bus.mappings.change(&mut bus.seen, |seen| {
    let (next, registers) = seen.associate(to, subscriber)?;
    let watched = next.watch(subscriber).map(|(watched, ())| watched);
    Some((watched.unwrap_or(next), registers))
  });
  if registers.is_some() {
    bus.debug_events().registered(subscriber);
  }
  registers.is_some()
}

/// [`ActorEventBus::publish`], except that it does not look whether the state
/// it saw last has been replaced.
fn publish_without_looking(bus: &mut ActorEventBus<i64>, event: &i64) {
  for recipient in bus.seen.subscribers_of(&(bus.classify)(event)) {
    recipient.tell(Message::new(*event), recipient.no_sender());
  }
}

// Negative controls the other way round: the traces of the model itself, on
// versions of the bus that break one rule each.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_swap_mbt_rejects_each_broken_version() {
  type Differs = fn(&SwapState, &SwapState) -> bool;
  let broken: [(&str, Version, &str, Differs); 5] = [
    (
      "refuses-at-a-held-lock",
      Version { lock: |lock| Box::new(RefusingLock(lock)), ..REAL },
      "findsItHeld",
      |model, rust| [BUS, CALLBACK].iter().any(|name| at(model, name) == WAITS && at(rust, name) == IDLE),
    ),
    ("computes-once", Version { callback: callback_that_computes_once, ..REAL }, "leaves", |model, rust| {
      model.table != rust.table || (at(model, CALLBACK) == IDLE && at(rust, CALLBACK) == LOCK)
    }),
    ("does-not-ask", Version { subscribe: subscribe_without_asking, ..REAL }, "leaves", |model, rust| {
      at(model, BUS) == LOCK && at(rust, BUS) == IDLE
    }),
    ("watches-at-once", Version { subscribe: subscribe_and_watch_at_once, ..REAL }, "leaves", |model, rust| {
      at(rust, BUS) == LOGS && model.table.watched != rust.table.watched
    }),
    ("publishes-without-looking", Version { publish: publish_without_looking, ..REAL }, "calls", |model, rust| {
      at(model, BUS) == LOCK && rust.outcome.finished == "publish"
    }),
  ];
  assert_all_rejected(broken.into_iter().map(|(name, version, at, differs)| {
    rejected_as_named(name, SwapDriver::new(version, Reached::default()), Some(at), differs, |observed| {
      replay_mbt(name, SPEC, None, SEED, SAMPLES, STEPS, observed)
    })
  }));
}
