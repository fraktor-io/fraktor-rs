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

//! Model-based tests that replay `specs/event_stream_unsubscriber.qnt` traces
//! against a real [`EventStream`] and its unsubscriber via `quint-connect`.
//!
//! Each trace gets a system on a [`HoldingBoundary`], three function references
//! as the subscribers 0 (the listener), 1, and 2, an actor of a second system
//! as subscriber 3, and a stream made on the first system whose unsubscriber
//! has not started. The boundary holds back the registration notices of the
//! stream (`pending`) and lets the system see one only when the trace delivers
//! it. Every other envelope goes through at once. A watch of subscriber 3
//! crosses to the second system and its notice comes back, so after each step
//! both systems run until neither has anything left to do.
//!
//! The unsubscriber is a function reference, and a function reference runs its
//! handler when a message is posted to it. So the `Terminated` it receives is
//! handled at once, where the model queues it in `terminatedQ` until
//! `deliverTerminated`: of the model's orders, the implementation takes only
//! those in which every `Terminated` is delivered as soon as it is queued. Until the queue is
//! empty the subscription table of the model still holds a subscriber the
//! implementation has already removed.
//!
//! How the actions run, from this module inside `event_stream`:
//!
//! - `listenerSubscribesBeforeStart`: `subscribe` of subscriber 0.
//! - `startUnsubscriber`: `start_unsubscriber`, then the registrations it
//!   posted are delivered in the same step. The system's own start registers
//!   inside the borrow it holds, which the model describes; a stream made
//!   later posts them instead.
//! - `startSystem(logDeadLetters, fault)`: `ActorSystem::with_setup` with the
//!   traced setting. Subscriber 0 becomes the actor resolved at
//!   `/system/deadLetterListener`, and the replay uses the system's stream.
//! - `subscribeOnSystemStream(s)`: `EventStream::subscribe` on that stream,
//!   then delivery of its registration notice.
//! - `subscribe(t, s)`, `unsubscribe(t, s)`: the table change of the stream,
//!   `bus.subscribe` or `bus.unsubscribe_all`. The notice waits with caller `t`.
//! - `post(t)`: the notice of caller `t`, `register_with_unsubscriber` for a
//!   subscribe and `notify_unsubscriber(.., false)` for an unsubscribe.
//! - `deliverNoticeWith`, `deliverNoticeOwnedOnlyBug`: the first held notice is
//!   let through, and the systems run until idle.
//! - `deliverTerminated` and `deliverTerminatedWith`: the unsubscriber has
//!   already handled `Terminated` during `stop`.
//! - `stop(s)`: `ActorSystem::stop` of subscriber `s` on the system that owns
//!   it, then a run until idle.
//!
//! The compared state, at every step: `started` (the stream has an
//! unsubscriber), `alive` (asked of the system that owns each subscriber),
//! `watched` (the executor's watch table for the unsubscriber), and `pending`
//! (the notices the boundary holds, in order).
//! `subscribed` (the subscription table) is compared where the model is
//! quiescent (nothing posted or queued and no notice waiting with a caller),
//! for the reason above. `terminatedQ`, `outbox`, `lockedBy`, `panicked`, and
//! `lastAction` are not compared: the replay has one thread, so its lends are
//! never refused.
//!
//! The negative controls replay delivery without the rechecks, a caller that
//! watches at once under the executor's lock (`watchAndUnlockBug` runs the
//! stream's post), and a delivery that watches only its own subscribers.
//! The system startup controls skip the listener or unsubscriber, or keep a
//! stopped actor subscribed. The replay uses the system's stream for all three.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec::Vec,
};
use core::num::NonZeroU32;

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use super::super::{EventStream, UnsubscriberNotice};
use crate::kernel::{
  actor::actor_path::ActorPath,
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::setup::ActorSystemSetup,
  actor::{
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    Props,
  },
  event::EventClass,
  executor::ShardBoundary,
  message::{Envelope, Message},
  sync::Arc,
  tests::{assert_all_rejected, pick_bool, pick_i64, rejected_as_named, run_mbt, run_mbt_with_step, ChannelBoundary},
};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::WakeSignal;

use core::time::Duration;
use std::io;
const SPEC: &str = "../../crates/fraktor-actor/specs/event_stream_unsubscriber.qnt";
const SEED: &str = "0x431";
const SAMPLES: usize = 60;
const STEPS: usize = 16;
const SYSTEM_NAME: &str = "EventStreamUnsubscriberMbt";
const LISTENER: i64 = 0;
const SYSTEM_SUBSCRIBER: i64 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
  Register,
  Unregister,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
struct Notice {
  kind: Kind,
  s: i64,
}

#[derive(Deserialize)]
struct SpecState {
  started: bool,
  alive: BTreeSet<i64>,
  subscribed: BTreeSet<i64>,
  watched: BTreeSet<i64>,
  pending: Vec<Notice>,
  #[serde(rename = "terminatedQ")]
  terminated_q: Vec<i64>,
  outbox: BTreeMap<i64, Vec<Notice>>,
  #[serde(rename = "lockedBy")]
  locked_by: i64,
}

#[derive(Debug, Eq, Deserialize)]
#[serde(from = "SpecState")]
struct EventStreamUnsubscriberState {
  started: bool,
  alive: BTreeSet<i64>,
  subscribed: BTreeSet<i64>,
  watched: BTreeSet<i64>,
  pending: Vec<Notice>,
  quiescent: bool,
}

impl From<SpecState> for EventStreamUnsubscriberState {
  fn from(spec: SpecState) -> Self {
    let quiescent = spec.pending.is_empty()
      && spec.terminated_q.is_empty()
      && spec.outbox.values().all(Vec::is_empty)
      && spec.locked_by == 0;
    Self {
      started: spec.started,
      alive: spec.alive,
      subscribed: spec.subscribed,
      watched: spec.watched,
      pending: spec.pending,
      quiescent,
    }
  }
}

impl PartialEq for EventStreamUnsubscriberState {
  fn eq(&self, other: &Self) -> bool {
    self.started == other.started
      && self.alive == other.alive
      && self.watched == other.watched
      && self.pending == other.pending
      && (!(self.quiescent && other.quiescent) || self.subscribed == other.subscribed)
  }
}

/// A boundary that holds back the registration notices until the replay lets
/// one through, and passes everything else to a [`ChannelBoundary`].
struct HoldingBoundary {
  inner: ChannelBoundary,
  held: Mutex<Vec<Envelope>>,
}

impl HoldingBoundary {
  fn held_notices(&self) -> Vec<(bool, ActorRef)> {
    self
      .held
      .lock()
      .iter()
      .filter_map(|envelope| envelope.message().downcast_ref::<UnsubscriberNotice>())
      .map(|notice| (notice.register, notice.subscriber.clone()))
      .collect()
  }

  /// Lets the first held envelope that `select` accepts through. Answers
  /// whether there was one.
  fn release_first(&self, select: impl Fn(&Message) -> bool) -> bool {
    let released = {
      let mut held = self.held.lock();
      held.iter().position(|envelope| select(envelope.message())).map(|index| held.remove(index))
    };
    match released {
      | Some(envelope) => {
        self.inner.post(envelope);
        true
      },
      | None => false,
    }
  }
}

impl ShardBoundary for HoldingBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.inner.failure_catcher()
  }

  fn post(&self, envelope: Envelope) {
    let message = envelope.message();
    if message.is::<UnsubscriberNotice>() {
      self.held.lock().push(envelope);
    } else {
      self.inner.post(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.inner.wake_signal()
  }

  fn close(&self) {
    self.inner.close();
  }
}

/// The id of the subscriber that the second system owns.
const FOREIGN: usize = 3;

struct World {
  system: ActorSystem,
  /// The second system, which owns subscriber 3.
  other: ActorSystem,
  boundary: Arc<HoldingBoundary>,
  stream: EventStream,
  /// Subscribers 0, 1, 2, and 3, indexed by id.
  subscribers: [ActorRef; 4],
}

enum StreamTarget {
  Additional,
  System(DeadLetterLogLimit),
}

impl World {
  fn new(target: StreamTarget) -> Self {
    let boundary = Arc::new(HoldingBoundary { inner: ChannelBoundary::new(), held: Mutex::new(Vec::new()) });
    let (mut system, stream, s0, s1) = match target {
      | StreamTarget::Additional => {
        let mut system = ActorSystem::new(SYSTEM_NAME, boundary.clone());
        let stream = EventStream::new(system.downgrade(), false);
        let [s0, s1] =
          [0, 1].map(|s| system.function_ref(&format!("subscriber-{s}"), |_: Option<&ActorRef>, _: Message| {}));
        (system, stream, s0, s1)
      },
      | StreamTarget::System(limit) => {
        let setup = ActorSystemSetup::empty().and(DeadLetterSettings::new(limit, None));
        let mut system = ActorSystem::with_setup(SYSTEM_NAME, boundary.clone(), setup);
        let stream = system.event_stream();
        let listener_path =
          ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}/system/deadLetterListener")).expect("listener path");
        let listener = system.resolve_actor_ref(&listener_path);
        let subscriber = system.actor_of(Props::empty());
        (system, stream, listener, subscriber)
      },
    };
    let mut other = ActorSystem::new("EventStreamUnsubscriberMbtOther", Arc::new(ChannelBoundary::new()));
    let s2 = system.function_ref("subscriber-2", |_: Option<&ActorRef>, _: Message| {});
    let foreign = other.actor_of(Props::empty());
    let mut world = Self { system, other, boundary, stream, subscribers: [s0, s1, s2, foreign] };
    world.settle();
    world
  }

  /// Runs both systems until neither has anything left to do: a watch of
  /// subscriber 3 goes to the second system, and its notice comes back.
  fn settle(&mut self) {
    for _ in 0..3 {
      self.system.run_until_idle();
      self.other.run_until_idle();
    }
    self.system.run_until_idle();
  }

  /// The system that owns subscriber `index`.
  fn owner_mut(&mut self, index: usize) -> &mut ActorSystem {
    if index == FOREIGN {
      &mut self.other
    } else {
      &mut self.system
    }
  }

  fn owner(&self, index: usize) -> &ActorSystem {
    if index == FOREIGN {
      &self.other
    } else {
      &self.system
    }
  }

  fn subscriber(&self, s: i64) -> Result<ActorRef> {
    usize::try_from(s)
      .ok()
      .and_then(|index| self.subscribers.get(index).cloned())
      .ok_or_else(|| io::Error::other(format!("unexpected subscriber `{s}`")).into())
  }

  fn id_of(&self, subscriber: &ActorRef) -> Result<i64> {
    self
      .subscribers
      .iter()
      .position(|candidate| candidate == subscriber)
      .map(|index| index as i64)
      .ok_or_else(|| io::Error::other(format!("unexpected subscriber {}", subscriber.path())).into())
  }

  fn unsubscriber(&self) -> Option<ActorRef> {
    self.stream.setup.with(|setup| setup.unsubscriber.clone())
  }

  fn settle_registration_notices(&mut self) {
    while self.boundary.release_first(|message| message.is::<UnsubscriberNotice>()) {
      self.settle();
    }
  }

  fn deliver_first(&mut self, select: impl Fn(&Message) -> bool) -> Result {
    if !self.boundary.release_first(select) {
      return Err(io::Error::other("the boundary holds nothing to deliver").into());
    }
    self.settle();
    Ok(())
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
    drop(self.other.terminate());
    self.other.run_until_idle();
  }
}

#[derive(Default)]
struct EventStreamUnsubscriberDriver {
  world: Option<World>,
  /// The notice each caller thread has not posted yet.
  outbox: [Option<(Kind, i64)>; 2],
}

impl EventStreamUnsubscriberDriver {
  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no stream before init").into())
  }

  fn outbox(&mut self, t: i64) -> Result<&mut Option<(Kind, i64)>> {
    usize::try_from(t - 1)
      .ok()
      .and_then(|index| self.outbox.get_mut(index))
      .ok_or_else(|| io::Error::other(format!("unexpected caller `{t}`")).into())
  }

  fn start_unsubscriber(&mut self) -> Result {
    let world = self.world()?;
    world.stream.start_unsubscriber();
    world.settle_registration_notices();
    Ok(())
  }

  fn start_system(&mut self, step: &Step) -> Result {
    let limit = if pick_bool(step, "logDeadLetters")? {
      DeadLetterLogLimit::Count(NonZeroU32::MIN)
    } else {
      DeadLetterLogLimit::Off
    };
    self.world = None;
    self.world = Some(World::new(StreamTarget::System(limit)));
    Ok(())
  }

  fn subscribe_on_system_stream(&mut self, step: &Step) -> Result {
    let world = self.world()?;
    let subscriber = world.subscriber(pick_i64(step, "s")?)?;
    world.stream.subscribe(Some(subscriber), EventClass::of::<i32>());
    world.settle_registration_notices();
    Ok(())
  }

  fn change_table(&mut self, step: &Step, kind: Kind) -> Result {
    let s = pick_i64(step, "s")?;
    let world = self.world()?;
    let subscriber = world.subscriber(s)?;
    match kind {
      | Kind::Register => {
        world.stream.bus.subscribe(Some(subscriber), EventClass::of::<i32>());
      },
      | Kind::Unregister => world.stream.bus.unsubscribe_all(&subscriber),
    }
    *self.outbox(pick_i64(step, "t")?)? = Some((kind, s));
    Ok(())
  }

  fn post(&mut self, t: i64) -> Result {
    let (kind, s) = self.outbox(t)?.take().ok_or_else(|| io::Error::other(format!("caller `{t}` holds nothing")))?;
    let world = self.world()?;
    let subscriber = world.subscriber(s)?;
    match kind {
      | Kind::Register => world.stream.register_with_unsubscriber(&subscriber),
      | Kind::Unregister => {
        let unsubscriber = world.unsubscriber().ok_or_else(|| io::Error::other("no unsubscriber to notify"))?;
        world.stream.notify_unsubscriber(unsubscriber, &subscriber, false);
      },
    }
    Ok(())
  }
}

impl State<EventStreamUnsubscriberDriver> for EventStreamUnsubscriberState {
  fn from_driver(driver: &EventStreamUnsubscriberDriver) -> Result<Self> {
    let world = driver.world.as_ref().ok_or_else(|| io::Error::other("no stream before init"))?;
    let unsubscriber = world.unsubscriber();
    let executor = world.system.executor_for_test();
    let mut alive = BTreeSet::new();
    let mut subscribed = BTreeSet::new();
    let mut watched = BTreeSet::new();
    for (index, subscriber) in world.subscribers.iter().enumerate() {
      let id = index as i64;
      if !world.owner(index).is_actor_terminated(subscriber) {
        alive.insert(id);
      }
      if world.stream.bus.has_subscriptions(subscriber) {
        subscribed.insert(id);
      }
      if unsubscriber.as_ref().is_some_and(|unsubscriber| executor.is_watching(unsubscriber, subscriber)) {
        watched.insert(id);
      }
    }
    let pending = world
      .boundary
      .held_notices()
      .iter()
      .map(|(register, subscriber)| {
        let kind = if *register { Kind::Register } else { Kind::Unregister };
        world.id_of(subscriber).map(|s| Notice { kind, s })
      })
      .collect::<Result<Vec<_>>>()?;
    let quiescent = pending.is_empty() && driver.outbox.iter().all(Option::is_none);
    Ok(Self { started: unsubscriber.is_some(), alive, subscribed, watched, pending, quiescent })
  }
}

impl Driver for EventStreamUnsubscriberDriver {
  type State = EventStreamUnsubscriberState;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => {
        self.world = None;
        self.world = Some(World::new(StreamTarget::Additional));
        self.outbox = [None, None];
        Ok(())
      },
      | "listenerSubscribesBeforeStart" => {
        let world = self.world()?;
        let listener = world.subscriber(0)?;
        world.stream.subscribe(Some(listener), EventClass::of::<i32>());
        Ok(())
      },
      | "startUnsubscriber" => self.start_unsubscriber(),
      | "startSystem" => self.start_system(step),
      | "subscribeOnSystemStream" => self.subscribe_on_system_stream(step),
      | "subscribe" => self.change_table(step, Kind::Register),
      | "unsubscribe" => self.change_table(step, Kind::Unregister),
      | "post" | "watchAndUnlockBug" => self.post(pick_i64(step, "t")?),
      | "lockToWatchBug" => Ok(()),
      | "deliverNoticeWith" | "deliverNoticeOwnedOnlyBug" => {
        self.world()?.deliver_first(|message| message.is::<UnsubscriberNotice>())
      },
      | "deliverTerminated" | "deliverTerminatedWith" => Ok(()),
      | "stop" => {
        let s = pick_i64(step, "s")?;
        let world = self.world()?;
        let subscriber = world.subscriber(s)?;
        let index = usize::try_from(s).map_err(|_| io::Error::other(format!("unexpected subscriber `{s}`")))?;
        world.owner_mut(index).stop(&subscriber);
        world.settle();
        Ok(())
      },
      | other => Err(io::Error::other(format!("unexpected unsubscriber action `{other}`")).into()),
    }
  }
}

fn assert_rust_rejects(
  step: &str,
  (samples, steps): (usize, usize),
  at: Option<&str>,
  differs: fn(&EventStreamUnsubscriberState, &EventStreamUnsubscriberState) -> bool,
) {
  let config = Config {
    test_name: format!("event_stream_unsubscriber_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(step, EventStreamUnsubscriberDriver::default(), at, differs, |observed| {
    run_test(observed, config)
  })]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn event_stream_unsubscriber_matches_quint_spec() {
  run_mbt(
    "event_stream_unsubscriber_matches_quint_spec",
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    EventStreamUnsubscriberDriver::default(),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn system_event_stream_matches_quint_through_subscriber_stop() {
  for step in ["stepSystemStart", "stepSystemStartOff"] {
    run_mbt_with_step(step, SPEC, step, SEED, 1, 4, EventStreamUnsubscriberDriver::default());
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_system_start_without_unsubscriber() {
  assert_rust_rejects("stepBugSystemWithoutUnsubscriber", (1, 1), Some("startSystem"), |model, rust| {
    !model.started
      && rust.started
      && model.subscribed == BTreeSet::from([LISTENER])
      && rust.subscribed == model.subscribed
      && model.watched.is_empty()
      && rust.watched == BTreeSet::from([LISTENER])
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_system_start_without_dead_letter_listener() {
  assert_rust_rejects("stepBugSystemWithoutListener", (1, 1), Some("startSystem"), |model, rust| {
    model.started
      && rust.started
      && !model.alive.contains(&LISTENER)
      && rust.alive.contains(&LISTENER)
      && model.subscribed.is_empty()
      && rust.subscribed == BTreeSet::from([LISTENER])
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_system_stream_keeping_a_stopped_subscriber() {
  assert_rust_rejects("stepBugSystemKeepsStoppedSubscriber", (1, 4), Some("deliverTerminatedWith"), |model, rust| {
    model.quiescent
      && rust.quiescent
      && model.alive == rust.alive
      && !rust.alive.contains(&SYSTEM_SUBSCRIBER)
      && model.watched == rust.watched
      && model.subscribed == BTreeSet::from([LISTENER, SYSTEM_SUBSCRIBER])
      && rust.subscribed == BTreeSet::from([LISTENER])
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_watch_without_the_register_recheck() {
  // The real executor rechecks before it watches.
  assert_rust_rejects("stepBugNoRegisterRecheck", (SAMPLES, STEPS), None, |model, rust| model.watched != rust.watched);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_unwatch_without_the_unregister_recheck() {
  // The real executor rechecks before it unwatches.
  assert_rust_rejects("stepBugNoUnregisterRecheck", (SAMPLES, STEPS), None, |model, rust| {
    model.watched != rust.watched
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_watch_at_once_under_the_lock() {
  // The real executor posts the notice instead of watching at once.
  assert_rust_rejects("stepBugLockToWatchRegister", (1, 4), Some("watchAndUnlockBug"), |model, rust| {
    model.watched == BTreeSet::from([1])
      && rust.watched.is_empty()
      && model.pending.is_empty()
      && rust.pending == [Notice { kind: Kind::Register, s: 1 }]
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_watch_only_the_subscribers_of_its_own_system() {
  // The real executor watches a subscriber of another system as well.
  assert_rust_rejects("stepBugOwnedOnlyForeignRegister", (1, 4), Some("deliverNoticeOwnedOnlyBug"), |model, rust| {
    model.watched.is_empty()
      && rust.watched == BTreeSet::from([FOREIGN as i64])
      && model.pending.is_empty()
      && rust.pending.is_empty()
  });
}
