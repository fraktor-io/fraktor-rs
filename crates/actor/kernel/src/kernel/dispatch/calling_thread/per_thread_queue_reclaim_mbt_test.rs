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

//! Replays `crates/actor/kernel/specs/impl/calling_thread_queue_reclaim_impl.qnt`
//! with `quint-connect` on a real [`CallingThreadQueue`] (#2882).
//!
//! The two visits of the sending context and the sweep are threads of their own. The
//! queue of the context stops a visit before and after its enqueue, and the sweep
//! before and after `has_messages`, so each step of the model is one stretch of real
//! code. `depart` changes the answer to whether the context is live.
//! After every step the replay compares whether the context has a queue, what waits
//! there, how many queues it has had, and where the sweep stands.

use alloc::{borrow::ToOwned, boxed::Box, format, string::String, sync::Arc as AllocArc, vec::Vec};
use core::cell::Cell;
use core::result::Result as CoreResult;
use core::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use core::{fmt, mem, time::Duration};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Mutex as StdMutex;
use std::thread::{self, JoinHandle};
use std::thread_local;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result, State, Step};
use serde::{Deserialize, Deserializer};

use super::{calling_system, unbounded_queue, CallingThreadQueue};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue};
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::dilated;

const SPEC: &str = "../../crates/actor/kernel/specs/impl/calling_thread_queue_reclaim_impl.qnt";
const MAIN: &str = "calling_thread_queue_reclaim_impl";
const SEED: &str = "0x2";
const SAMPLES: usize = 40;
const STEPS: usize = 25;
const WAIT: Duration = Duration::from_secs(5);

/// The context that made the mailbox, and the one that sends.
const MAKER: usize = 1;
const SENDER: usize = 2;

#[derive(Clone, Copy, PartialEq)]
enum Role {
  Replay,
  First,
  Second,
  Sweep,
}

thread_local! {
  static ROLE: Cell<Role> = const { Cell::new(Role::Replay) };
  static CONTEXT: Cell<usize> = const { Cell::new(MAKER) };
}

#[derive(Debug, PartialEq)]
enum Event {
  Stopped,
  Ended,
}

/// Where a thread waits until the replay takes its next step. A walk that ends
/// drops the other end, and the thread then runs on.
struct Stop {
  events: Sender<Event>,
  steps: Receiver<()>,
}

type StopSlot = AllocArc<StdMutex<Option<Stop>>>;

fn stop_here(slot: &StopSlot) {
  if let Some(stop) = &*slot.lock().unwrap() {
    drop(stop.events.send(Event::Stopped));
    // An error means that the walk has ended, and the thread runs on.
    match stop.steps.recv() {
      | Ok(()) | Err(_) => {},
    }
  }
}

/// The stops of the first visit, the second one and the sweep.
#[derive(Clone, Default)]
struct Slots {
  first: StopSlot,
  second: StopSlot,
  sweep: StopSlot,
}

impl Slots {
  fn of(&self, role: Role) -> Option<&StopSlot> {
    match role {
      | Role::Replay => None,
      | Role::First => Some(&self.first),
      | Role::Second => Some(&self.second),
      | Role::Sweep => Some(&self.sweep),
    }
  }
}

struct SteppedQueue {
  inner: Arc<dyn MessageQueue>,
  slots: Slots,
}

impl SteppedQueue {
  fn stepped<R>(&self, roles: &[Role], body: impl FnOnce() -> R) -> R {
    let role = ROLE.get();
    let Some(slot) = self.slots.of(role).filter(|_| roles.contains(&role)) else {
      return body();
    };
    stop_here(slot);
    let result = body();
    stop_here(slot);
    result
  }
}

impl MessageQueue for SteppedQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> CoreResult<(), Envelope> {
    self.stepped(&[Role::First, Role::Second], || self.inner.enqueue_classified(envelope))
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.stepped(&[Role::Sweep], || self.inner.has_messages())
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }
}

/// A thread that the replay takes from stop to stop.
struct Stepped {
  slot: StopSlot,
  events: Receiver<Event>,
  steps: Sender<()>,
  thread: JoinHandle<()>,
}

impl Stepped {
  fn spawn(role: Role, slots: &Slots, body: impl FnOnce() + Send + 'static) -> Self {
    let slot = slots.of(role).expect("a role that stops");
    let (event_sender, events) = channel();
    let (steps, step_receiver) = channel();
    *slot.lock().unwrap() = Some(Stop { events: event_sender.clone(), steps: step_receiver });
    let thread = thread::spawn(move || {
      ROLE.set(role);
      CONTEXT.set(SENDER);
      body();
      drop(event_sender.send(Event::Ended));
    });
    Self { slot: AllocArc::clone(slot), events, steps, thread }
  }

  fn next_event(&self) -> Event {
    self.events.recv_timeout(dilated(WAIT)).expect("the thread stops or ends")
  }

  fn step(&self) -> Event {
    self.steps.send(()).expect("the thread waits for its next step");
    self.next_event()
  }

  fn finish(self) {
    drop(self.steps);
    self.thread.join().expect("the thread ends");
    self.slot.lock().unwrap().take();
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum Registration {
  Gone,
  Registered,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
enum Sweep {
  Resting,
  Looking,
  Looked,
}

/// A value of a Quint sum type, without what it carries.
#[derive(Deserialize)]
struct Tagged<T> {
  tag: T,
}

fn tag_of<'de, T: Deserialize<'de>, D: Deserializer<'de>>(deserializer: D) -> CoreResult<T, D::Error> {
  Tagged::deserialize(deserializer).map(|tagged| tagged.tag)
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  #[serde(deserialize_with = "tag_of")]
  entry: Registration,
  #[serde(deserialize_with = "tag_of")]
  sweep: Sweep,
  queued: i64,
  made: i64,
}

struct World {
  system: ActorSystem,
  queue: AllocArc<CallingThreadQueue>,
  made: AllocArc<AtomicI64>,
  slots: Slots,
  departed: AllocArc<AtomicBool>,
  first: Option<Stepped>,
  second: Option<Stepped>,
  sweeper: Option<Stepped>,
  sweep: Sweep,
  /// The sweep has found the queue drained, and a sender has come since.
  is_visited_since: bool,
  found_drained: bool,
}

impl World {
  fn new() -> Self {
    let (slots, made, departed) = (Slots::default(), AllocArc::new(AtomicI64::new(0)), AllocArc::default());
    let (queue_slots, count, asked) = (slots.clone(), AllocArc::clone(&made), AllocArc::<AtomicBool>::clone(&departed));
    let make = move || -> Arc<dyn MessageQueue> {
      count.fetch_add(1, Ordering::SeqCst);
      Arc::from(Box::new(SteppedQueue { inner: unbounded_queue(), slots: queue_slots.clone() }) as Box<dyn MessageQueue>)
    };
    let queue = CallingThreadQueue::with_initial(
      unbounded_queue(),
      Box::new(make),
      Arc::from(Box::new(|| CONTEXT.get()) as Box<dyn Fn() -> usize + Send + Sync>),
      Box::new(move |context| Some(context != SENDER || !asked.load(Ordering::SeqCst))),
      &SpinLockFactory,
    );
    Self {
      system: calling_system("CallingReclaimMbt"),
      queue: AllocArc::new(queue),
      made,
      slots,
      departed,
      first: None,
      second: None,
      sweeper: None,
      sweep: Sweep::Resting,
      is_visited_since: false,
      found_drained: false,
    }
  }

  fn enter(&mut self, role: Role) -> Stepped {
    self.is_visited_since |= self.found_drained;
    let queue = AllocArc::clone(&self.queue);
    let no_sender = self.system.dead_letters();
    let envelope = Envelope::new(no_sender.clone(), Message::new("sent"), no_sender);
    let sender = Stepped::spawn(role, &self.slots, move || {
      assert!(queue.enqueue(envelope).is_ok(), "an unbounded queue takes every message");
    });
    assert_eq!(sender.next_event(), Event::Stopped, "the sender stops before its enqueue");
    sender
  }

  fn place(sender: Option<&Stepped>) {
    assert_eq!(sender.expect("a sender inside").step(), Event::Stopped, "the sender stops after its enqueue");
  }

  fn leave(sender: Option<Stepped>) {
    let sender = sender.expect("a sender that has placed its message");
    assert_eq!(sender.step(), Event::Ended);
    sender.finish();
  }

  fn start_sweep(&mut self) {
    let queue = AllocArc::clone(&self.queue);
    let sweeper = Stepped::spawn(Role::Sweep, &self.slots, move || queue.reclaim_departed());
    match sweeper.next_event() {
      | Event::Stopped => (self.sweep, self.sweeper) = (Sweep::Looking, Some(sweeper)),
      | Event::Ended => sweeper.finish(),
    }
  }

  fn finish_sweep(&mut self) {
    let sweeper = self.sweeper.take().expect("a sweep that has looked");
    assert_eq!(sweeper.step(), Event::Ended);
    sweeper.finish();
    self.sweep = Sweep::Resting;
    self.found_drained = false;
  }

  fn take(&self) {
    let context = CONTEXT.replace(SENDER);
    assert!(self.queue.dequeue().is_some(), "a message of the model waits");
    CONTEXT.set(context);
  }

  fn apply(&mut self, action: &str) -> Result {
    match action {
      | "enter" => self.first = Some(self.enter(Role::First)),
      | "enterSecond" => self.second = Some(self.enter(Role::Second)),
      | "place" => Self::place(self.first.as_ref()),
      | "placeSecond" => Self::place(self.second.as_ref()),
      | "leave" | "mutantLeaveClearsTheCount" => Self::leave(self.first.take()),
      | "leaveSecond" => Self::leave(self.second.take()),
      | "take" => self.take(),
      | "depart" => self.departed.store(true, Ordering::SeqCst),
      | "startSweep" | "passSweep" | "mutantStartSweepIgnoresVisitor" | "mutantStartSweepIgnoresLife" => {
        self.start_sweep();
      },
      | "look" => {
        assert_eq!(self.sweeper.as_ref().expect("a sweep that looks").step(), Event::Stopped);
        self.sweep = Sweep::Looked;
        self.found_drained = self.observed().queued == 0;
      },
      | "finish" | "mutantFinishIgnoresVisits" | "mutantFinishIgnoresMessages" | "mutantFinishKeepsAll" => {
        self.finish_sweep();
      },
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observed(&self) -> Observed {
    let registered = self.queue.queues.get(SENDER);
    Observed {
      entry: if registered.is_some() { Registration::Registered } else { Registration::Gone },
      sweep: self.sweep,
      queued: registered.map_or(0, |queue| queue.number_of_messages() as i64),
      made: self.made.load(Ordering::SeqCst),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    for thread in [self.first.take(), self.second.take(), self.sweeper.take()].into_iter().flatten() {
      thread.finish();
    }
  }
}

/// The first state of a walk in which the model and the queue differ.
#[derive(Debug)]
struct Divergence {
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Default)]
struct Walks {
  current: Option<World>,
  started: usize,
  action: String,
  compared: BTreeSet<String>,
  /// Sweeps that found the queue drained, and kept it because of a visit meanwhile.
  visited_meanwhile: usize,
  divergences: Vec<Divergence>,
}

impl Walks {
  fn apply(&mut self, action: &str) -> Result {
    action.clone_into(&mut self.action);
    if action == "start" {
      self.started += 1;
      self.current = Some(World::new());
      return Ok(());
    }
    self.current.as_mut().map_or(Ok(()), |world| world.apply(action))
  }

  fn compare(&mut self, model: &Observed) {
    let Some(world) = &mut self.current else { return };
    let real = world.observed();
    if self.action == "finish" {
      self.visited_meanwhile += usize::from(mem::take(&mut world.is_visited_since));
    }
    self.compared.insert(self.action.clone());
    if real != *model {
      self.current = None;
      let action = mem::take(&mut self.action);
      self.divergences.push(Divergence { action, model: model.clone(), real });
    }
  }
}

/// The state of the model, or the walks that compare themselves with it.
enum Compared {
  Model(Observed),
  Walks(Rc<RefCell<Walks>>),
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(model) => model.fmt(f),
      | Self::Walks(walks) => walks.borrow().divergences.fmt(f),
    }
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> CoreResult<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      state: Observed,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.state))
  }
}

impl PartialEq for Compared {
  /// Notes a divergence and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

struct ReclaimDriver(Rc<RefCell<Walks>>);

impl State<ReclaimDriver> for Compared {
  fn from_driver(driver: &ReclaimDriver) -> Result<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl ReplayDriver for ReclaimDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.0.borrow_mut().apply(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReclaimDriver {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of the model that take `step`.
fn replay(step: &str) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(MAIN.to_owned()),
      init: Some("start".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let driver = ReclaimDriver(Rc::clone(&walks));
  if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let walks = walks.take();
  assert_eq!(walks.started, SAMPLES, "{step}: every walk is replayed");
  walks
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_queue_reclaim_matches_quint_spec() {
  let walks = replay("step");
  assert!(walks.divergences.is_empty(), "the queue left the model: {:#?}", walks.divergences);
  let expected = [
    "depart",
    "enter",
    "enterSecond",
    "finish",
    "leave",
    "leaveSecond",
    "look",
    "passSweep",
    "place",
    "placeSecond",
    "start",
    "startSweep",
    "take",
  ];
  assert_eq!(walks.compared.into_iter().collect::<Vec<_>>(), expected);
  assert!(walks.visited_meanwhile > 0, "a walk visits a queue that a sweep has found drained");
}

/// Replays the walks of a broken sweep and gives where the real queue left them.
fn replay_mutant(step: &str) -> Vec<Divergence> {
  let divergences = replay(step).divergences;
  assert!(!divergences.is_empty(), "the queue must leave {step}");
  divergences
}

/// The last look at a context forgets, or keeps, what the real sweep does not.
fn leaves_at_the_finish(divergences: &[Divergence], action: &str, model_entry: Registration, real_entry: Registration) {
  for Divergence { action: found, model, real } in divergences {
    assert_eq!((found.as_str(), model.entry, real.entry), (action, model_entry, real_entry), "the finish of {action}");
  }
}

/// The model takes up a queue that the real sweep passes.
fn leaves_at_the_start(divergences: &[Divergence], action: &str) {
  for Divergence { action: found, model, real } in divergences {
    let found = (found.as_str(), model.sweep, real.sweep);
    assert_eq!(found, (action, Sweep::Looking, Sweep::Resting), "the start of {action}");
  }
}

/// Each broken sweep leaves the real one at its own step.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn calling_thread_queue_reclaim_rejects_each_mutant() {
  let (gone, registered) = (Registration::Gone, Registration::Registered);
  let ignores_visits = replay_mutant("mutantStepIgnoresVisits");
  leaves_at_the_finish(&ignores_visits, "mutantFinishIgnoresVisits", gone, registered);
  let ignores_messages = replay_mutant("mutantStepIgnoresMessages");
  leaves_at_the_finish(&ignores_messages, "mutantFinishIgnoresMessages", gone, registered);
  let keeps_all = replay_mutant("mutantStepKeepsAll");
  leaves_at_the_finish(&keeps_all, "mutantFinishKeepsAll", registered, gone);

  // A sweep passes a queue with a visitor and the queue of a live context. A flag that
  // the first visitor clears shows at the next sweep, while the second one is there.
  let ignores_visitor = replay_mutant("mutantStepIgnoresVisitor");
  leaves_at_the_start(&ignores_visitor, "mutantStartSweepIgnoresVisitor");
  let ignores_life = replay_mutant("mutantStepIgnoresLife");
  leaves_at_the_start(&ignores_life, "mutantStartSweepIgnoresLife");
  let clears_the_count = replay_mutant("mutantStepClearsTheCount");
  leaves_at_the_start(&clears_the_count, "startSweep");
}
