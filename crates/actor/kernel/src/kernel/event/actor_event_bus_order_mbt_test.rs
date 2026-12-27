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

//! Model-based tests that replay `specs/actor_event_bus_order.qnt` traces
//! against [`ActorEventBus`], via `quint-connect`.
//!
//! Each trace gets a system with four subscribers, all function references.
//! Subscriber `n` of the spec is the one whose name is the `n`-th letter, so
//! the ranks follow [`ActorRef::compare_to`]; the subscribers are created from
//! the last rank to the first, so their identifiers run against it. Classifier
//! 1 is a function reference of its own and classifier 2 is subscriber 3, as
//! the spec's `SAME_ACTOR` says. An event is the number of its classifier.
//!
//! - `subscribe(s, c)` and `bugSubscribe(s, c)`: `subscribe` of subscriber `s`
//!   to classifier `c`.
//! - `unsubscribe(s, c)`, `bugUnsubscribeKeepsWatch(s, c)`, and
//!   `bugUnsubscribeDefersDebug(s, c)`: `unsubscribe` of subscriber `s` from
//!   classifier `c`.
//! - `unsubscribeAll(s)`, `bugUnsubscribeAllKeepsClassifier(s, keepC)`, and
//!   `bugUnsubscribeAllKeepsWatch(s)`: `unsubscribe_all` of subscriber `s`.
//! - `stop(s)` and `bugStopKeepsClassifier(s)`: the system stops subscriber `s`
//!   and runs until idle, so the bus's termination callback sees it.
//!
//! The compared state is read from the bus's table after each step:
//! `members` holds `(c, s)` for each subscriber `s` the set of classifier `c`
//! holds, `before` holds `(c, x, y)` when the set puts `x` before `y`, and
//! `lastUnregisterDebug` records each subscriber for which the bus published
//! `"unregistered watch of <path> in <bus>"` on the event stream during the
//! step. Each step also publishes one event to each classifier and fails unless
//! the running subscribers of the set receive it in the set's order; a stopped
//! subscriber the set still holds gets it as a dead letter.
//!
//! The negative controls replay the spec's broken steps. `bugSubscribe`
//! appends in subscription order; the bus keeps the order, so the replay stops
//! on `before`. `bugStopKeepsClassifier` keeps the set of a stopped subscriber
//! as a classifier; the bus drops it, so the replay stops on `members`.
//! `bugUnsubscribeKeepsWatch` keeps the watch until the last pair goes; the bus
//! unwatches at the first removed pair, so a later `stop` keeps the
//! subscriber's other pairs and the replay stops on `members`.
//! `bugUnsubscribeDefersDebug` defers the `unregistered watch` Debug log until
//! the last pair goes (#109); the bus emits it on partial unsubscribe, so the
//! replay stops on `lastUnregisterDebug`.
//! `bugUnsubscribeAllKeepsClassifier` leaves the subscriber in classifier
//! `keepC` after the one-argument unsubscribe (#661); the bus removes it from
//! every classifier, so the replay stops on `members`.
//!
//! The spec names no system, because Pekko's unsubscriber watches a subscriber
//! wherever it lives (ActorClassificationUnsubscriber.scala:44-50). So the same
//! traces also run with the subscribers of [`FOREIGN`] in a second system
//! (#2830). Its negative control ends the watch of such a subscriber behind the
//! back of the bus, which is the shape before #2830: no end in another system
//! reached the bus. That replay stops on `members` after a `stop`.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec,
  vec::Vec,
};
use core::cmp::Ordering;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use super::super::ActorEventBus;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::logging::{Debug as LoggingDebug, LogEvent},
  event::EventClass,
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, pick_i64, rejected_as_named, replay_mbt, run_mbt_with_step, ChannelBoundary},
};

use core::mem;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/actor_event_bus_order_contract.qnt";
const BUS_NAME: &str = "ActorEventBusOrderMbt.Bus";
const SEED: &str = "0x1554";
const SAMPLES: usize = 60;
const STEPS: usize = 10;
const CLASSIFIERS: [i64; 2] = [1, 2];
const NAMES: [&str; 4] = ["a", "b", "c", "d"];
/// The subscribers that [`Placement::TwoSystems`] puts into the second system.
/// Subscriber 3 is classifier 2 as well.
const FOREIGN: [usize; 2] = [1, 3];
/// Both systems have this name. So the addresses are equal, and the ranks still
/// follow [`ActorRef::compare_to`].
const SYSTEM_NAME: &str = "ActorEventBusOrderMbt";

/// Where the subscribers live, and whether the bus hears of the end of those in
/// the second system.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Placement {
  #[default]
  OneSystem,
  TwoSystems,
  TwoSystemsUnheard,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ActorEventBusOrderState {
  members: BTreeSet<(i64, i64)>,
  before: BTreeSet<(i64, i64, i64)>,
  #[serde(rename = "lastUnregisterDebug")]
  last_unregister_debug: BTreeSet<i64>,
  #[serde(rename = "lastSenders")]
  last_senders: BTreeSet<(i64, String)>,
  #[serde(rename = "lastSubscribeAccepted")]
  last_subscribe_accepted: bool,
}

/// Each subscriber's rank with the sender its event carried.
type SenderLog = Arc<Mutex<Vec<(i64, Option<ActorRef>)>>>;

struct World {
  system: ActorSystem,
  other: ActorSystem,
  placement: Placement,
  bus: ActorEventBus<i64>,
  classifiers: Vec<ActorRef>,
  subscribers: Vec<ActorRef>,
  received: Arc<Mutex<Vec<i64>>>,
  senders: SenderLog,
  debug_log: Arc<Mutex<Vec<String>>>,
}

impl World {
  fn new() -> Self {
    Self::with_placement(Placement::OneSystem)
  }

  fn with_placement(placement: Placement) -> Self {
    let mut system = ActorSystem::new(SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
    let mut other = ActorSystem::new(SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
    let received = Arc::new(Mutex::new(Vec::new()));
    let senders = Arc::new(Mutex::new(Vec::new()));
    let debug_log = Arc::new(Mutex::new(Vec::new()));
    let mut subscribers: Vec<ActorRef> = NAMES
      .iter()
      .enumerate()
      .rev()
      .map(|(rank, name)| {
        let received = Arc::clone(&received);
        let senders = Arc::clone(&senders);
        let home = if placement != Placement::OneSystem && FOREIGN.contains(&rank) { &mut other } else { &mut system };
        home.function_ref(name, move |sender: Option<&ActorRef>, message: Message| {
          if message.is::<i64>() {
            received.lock().push(rank as i64);
            senders.lock().push((rank as i64, sender.cloned()));
          }
        })
      })
      .collect();
    subscribers.reverse();
    let debug_listener = {
      let debug_log = Arc::clone(&debug_log);
      system.function_ref("debug_listener", move |_, message: Message| {
        let text = message.downcast_ref::<LoggingDebug>().and_then(LogEvent::message);
        if let Some(line) = text.filter(|line| line.ends_with(BUS_NAME)) {
          debug_log.lock().push(String::from(line));
        }
      })
    };
    let subscribed = system.event_stream().subscribe(Some(debug_listener), EventClass::of::<LoggingDebug>());
    assert!(subscribed, "debug listener subscription must succeed");
    let classifiers = vec![system.function_ref("classifier1", |_, _| {}), subscribers[3].clone()];
    let bus = ActorEventBus::new(system.downgrade(), system.event_stream(), BUS_NAME, true, {
      let classifiers = classifiers.clone();
      move |event: &i64| classifiers[(*event - 1) as usize].clone()
    });
    debug_log.lock().clear();
    Self { system, other, placement, bus, classifiers, subscribers, received, senders, debug_log }
  }

  fn clear_debug_log(&mut self) {
    self.debug_log.lock().clear();
  }

  /// Returns, in the order the bus published them, the Debug lines recorded
  /// since the last take.
  fn take_debug_log(&mut self) -> Vec<String> {
    mem::take(&mut *self.debug_log.lock())
  }

  /// Returns each subscriber for which the bus published
  /// `"unregistered watch of <path> in <bus>"` since the last take.
  fn take_unregister_debug(&mut self) -> BTreeSet<i64> {
    let log = self.take_debug_log();
    (0..NAMES.len() as i64).filter(|rank| log.contains(&self.unregistered(*rank))).collect()
  }

  fn unregistered(&self, s: i64) -> String {
    format!("unregistered watch of {} in {BUS_NAME}", self.subscribers[s as usize])
  }

  fn registered(&self, s: i64) -> String {
    format!("registered watch for {} in {BUS_NAME}", self.subscribers[s as usize])
  }

  fn terminated(&self, s: i64) -> String {
    format!("actor {} has terminated, unsubscribing it from {BUS_NAME}", self.subscribers[s as usize])
  }

  fn subscribe(&mut self, s: i64, c: i64) -> bool {
    let (subscriber, classifier) = self.pair(s, c).expect("pair in range");
    let added = self.bus.subscribe(subscriber, classifier);
    self.system.run_until_idle();
    added
  }

  fn unsubscribe(&mut self, s: i64, c: i64) -> bool {
    let (subscriber, classifier) = self.pair(s, c).expect("pair in range");
    let removed = self.bus.unsubscribe(&subscriber, &classifier);
    self.system.run_until_idle();
    removed
  }

  fn unsubscribe_all(&mut self, s: i64) {
    let subscriber = self.subscriber(s).expect("subscriber in range");
    self.bus.unsubscribe_all(&subscriber);
    self.system.run_until_idle();
  }

  fn held(&mut self, c: i64) -> Vec<i64> {
    self.tables().expect("delivery matches the subscription table").remove(&c).expect("known classifier")
  }

  /// Publishes one event to classifier `c` and returns each subscriber it
  /// reached with the sender it carried: `noSender` for none, `subscriber`
  /// for the subscriber itself.
  fn publish(&mut self, c: i64) -> Result<BTreeSet<(i64, String)>> {
    self.senders.lock().clear();
    self.bus.publish(&c);
    self.system.run_until_idle();
    let reached = mem::take(&mut *self.senders.lock());
    reached
      .into_iter()
      .map(|(rank, sender)| match sender {
        | None => Ok((rank, String::from("noSender"))),
        | Some(sender) if sender == self.subscribers[rank as usize] => Ok((rank, String::from("subscriber"))),
        | Some(sender) => Err(io::Error::other(format!("subscriber {rank} received the event from {sender}")).into()),
      })
      .collect()
  }

  fn pair(&self, s: i64, c: i64) -> Result<(ActorRef, ActorRef)> {
    let subscriber = usize::try_from(s).ok().and_then(|index| self.subscribers.get(index).cloned());
    let classifier = usize::try_from(c - 1).ok().and_then(|index| self.classifiers.get(index).cloned());
    match (subscriber, classifier) {
      | (Some(subscriber), Some(classifier)) => Ok((subscriber, classifier)),
      | _ => Err(io::Error::other(format!("pair `({s}, {c})` out of range")).into()),
    }
  }

  fn subscriber(&self, s: i64) -> Result<ActorRef> {
    usize::try_from(s)
      .ok()
      .and_then(|index| self.subscribers.get(index).cloned())
      .ok_or_else(|| io::Error::other(format!("subscriber `{s}` out of range")).into())
  }

  fn is_foreign(&self, s: i64) -> bool {
    self.placement != Placement::OneSystem && usize::try_from(s).is_ok_and(|rank| FOREIGN.contains(&rank))
  }

  fn stop(&mut self, s: i64) -> Result {
    let subscriber = self.subscriber(s)?;
    if self.placement == Placement::TwoSystemsUnheard {
      if let Some(watcher) = &self.bus.foreign_watcher {
        self.system.downgrade().unwatch(watcher, &subscriber);
      }
    }
    let home = if self.is_foreign(s) { &mut self.other } else { &mut self.system };
    home.stop(&subscriber);
    self.other.run_until_idle();
    self.system.run_until_idle();
    Ok(())
  }

  /// Returns, for each classifier, the ranks of the subscribers its set holds
  /// in the bus's order, after checking that one event published to it
  /// reaches the running ones in that order. A stopped subscriber the set
  /// still holds gets the event as a dead letter, so it is not among the
  /// recipients.
  fn tables(&mut self) -> Result<BTreeMap<i64, Vec<i64>>> {
    let walks = self.walks();
    let mappings = self.bus.mappings.get();
    let mut tables = BTreeMap::new();
    for (index, c) in CLASSIFIERS.iter().enumerate() {
      let mut ranks = Vec::new();
      let mut running = Vec::new();
      for subscriber in mappings.subscribers_of(&self.classifiers[index]) {
        let rank = self
          .subscribers
          .iter()
          .position(|known| known == subscriber)
          .ok_or_else(|| io::Error::other(format!("unknown subscriber {subscriber}")))? as i64;
        ranks.push(rank);
        if !self.system.is_actor_terminated(subscriber) {
          running.push(rank);
        }
      }
      if walks[c] != running {
        return Err(
          io::Error::other(format!(
            "classifier {c} delivered to {:?}, not to its running subscribers {running:?} in order",
            walks[c]
          ))
          .into(),
        );
      }
      tables.insert(*c, ranks);
    }
    Ok(tables)
  }

  fn walks(&mut self) -> BTreeMap<i64, Vec<i64>> {
    CLASSIFIERS
      .iter()
      .map(|c| {
        self.received.lock().clear();
        self.bus.publish(c);
        self.system.run_until_idle();
        (*c, self.received.lock().clone())
      })
      .collect()
  }
}

#[derive(Default)]
struct ActorEventBusOrderDriver {
  placement: Placement,
  world: Option<World>,
  walks: BTreeMap<i64, Vec<i64>>,
  last_unregister_debug: BTreeSet<i64>,
  last_senders: BTreeSet<(i64, String)>,
  last_subscribe_accepted: bool,
}

impl ActorEventBusOrderDriver {
  fn with_placement(placement: Placement) -> Self {
    Self { placement, ..Self::default() }
  }

  fn world(&mut self) -> Result<&mut World> {
    self.world.as_mut().ok_or_else(|| io::Error::other("no bus before init").into())
  }
}

impl State<ActorEventBusOrderDriver> for ActorEventBusOrderState {
  fn from_driver(driver: &ActorEventBusOrderDriver) -> Result<Self> {
    let mut members = BTreeSet::new();
    let mut before = BTreeSet::new();
    for (c, walk) in &driver.walks {
      for (i, x) in walk.iter().enumerate() {
        members.insert((*c, *x));
        before.extend(walk[i + 1..].iter().map(|y| (*c, *x, *y)));
      }
    }
    Ok(Self {
      members,
      before,
      last_unregister_debug: driver.last_unregister_debug.clone(),
      last_senders: driver.last_senders.clone(),
      last_subscribe_accepted: driver.last_subscribe_accepted,
    })
  }
}

impl ReplayDriver for ActorEventBusOrderDriver {
  type State = ActorEventBusOrderState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    self.last_senders.clear();
    self.last_unregister_debug.clear();
    self.last_subscribe_accepted = false;
    if let Some(world) = self.world.as_mut() {
      world.clear_debug_log();
    }
    match step.action_taken() {
      | "init" => {
        if let Some(old) = self.world.replace(World::with_placement(self.placement)) {
          old.system.terminate();
          old.other.terminate();
        }
      },
      | "subscribe" | "bugSubscribe" | "bugSubscribeSelfSubscribed" => {
        let world = self.world()?;
        let (subscriber, classifier) = world.pair(pick_i64(step, "s")?, pick_i64(step, "c")?)?;
        let accepted = world.bus.subscribe(subscriber, classifier);
        world.system.run_until_idle();
        self.last_subscribe_accepted = accepted;
      },
      | "unsubscribe" | "bugUnsubscribeKeepsWatch" | "bugUnsubscribeDefersDebug" => {
        let world = self.world()?;
        let (subscriber, classifier) = world.pair(pick_i64(step, "s")?, pick_i64(step, "c")?)?;
        world.bus.unsubscribe(&subscriber, &classifier);
        world.system.run_until_idle();
      },
      | "unsubscribeAll" | "bugUnsubscribeAllKeepsClassifier" | "bugUnsubscribeAllKeepsWatch" => {
        let world = self.world()?;
        let subscriber = world.subscriber(pick_i64(step, "s")?)?;
        world.bus.unsubscribe_all(&subscriber);
        world.system.run_until_idle();
      },
      | "stop" | "bugStopKeepsClassifier" => self.world()?.stop(pick_i64(step, "s")?)?,
      | "publish" | "bugPublishFromSubscriber" => self.last_senders = self.world()?.publish(pick_i64(step, "c")?)?,
      | other => return Err(io::Error::other(format!("unexpected actor event bus order action `{other}`")).into()),
    }
    self.last_unregister_debug = self.world()?.take_unregister_debug();
    self.walks = self.world()?.tables()?;
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ActorEventBusOrderDriver {
  type State = ActorEventBusOrderState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
fn the_subscribers_are_created_against_their_order() {
  let world = World::new();
  for pair in world.subscribers.windows(2) {
    assert_eq!(pair[0].compare_to(&pair[1]), Ordering::Less, "{} orders before {}", pair[0], pair[1]);
  }
  let names: Vec<String> = world.subscribers.iter().map(|subscriber| subscriber.path().name().into()).collect();
  assert_eq!(names, NAMES);
  world.system.terminate();
}

#[test]
fn publish_delivers_in_the_order_of_compare_to_not_of_subscription() {
  let mut world = World::new();
  let classifier = world.classifiers[0].clone();
  for rank in [3, 0, 2, 1] {
    assert!(world.bus.subscribe(world.subscribers[rank].clone(), classifier.clone()));
  }
  assert!(!world.bus.subscribe(world.subscribers[0].clone(), classifier), "a held pair is not added twice");
  let walks = world.walks();
  assert_eq!(walks[&1], vec![0, 1, 2, 3]);
  assert_eq!(walks[&2], Vec::<i64>::new());
  world.system.terminate();
}

// #1596, Pekko v2.0.0 event/EventBus.scala:332-364: the stop of a watched
// subscriber that is also a classifier drops the subscriptions to it as a
// classifier, and the subscriber of that classifier stays watched.
#[test]
fn stopping_a_subscriber_that_is_a_classifier_drops_both_sides() {
  let mut world = World::new();
  let (first, as_classifier) = world.pair(0, 2).expect("subscriber 0 and classifier 2");
  let (stopping, other) = world.pair(3, 1).expect("subscriber 3 and classifier 1");
  assert!(world.bus.subscribe(first.clone(), as_classifier.clone()));
  assert!(world.bus.subscribe(stopping, other));
  world.stop(3).expect("subscriber 3 stops");
  let walks = world.walks();
  assert_eq!(walks[&1], Vec::<i64>::new());
  assert_eq!(walks[&2], Vec::<i64>::new(), "the set of the stopped actor as a classifier is gone");
  assert!(!world.bus.unsubscribe(&first, &as_classifier), "the pair is gone, so unsubscribe answers false");
  assert!(world.bus.subscribe(first, as_classifier), "subscribing again adds a new pair");
  world.system.terminate();
}

#[test]
fn classifier_termination_stashes_unregister_and_later_registrations() {
  for (already_stopped, empty_classifier) in [(false, false), (true, false), (false, true)] {
    let mut world = World::new();
    let (first, classifier) = world.pair(0, 2).expect("classifier 2 is subscriber 3");
    let (stopping, other) = world.pair(3, 1).expect("subscriber 3");
    assert!(world.bus.subscribe(first.clone(), classifier.clone()));
    if empty_classifier {
      assert!(world.bus.unsubscribe(&first, &classifier));
      world.system.run_until_idle();
      assert_eq!(world.take_unregister_debug(), BTreeSet::from([0]));
    }
    if already_stopped {
      world.stop(3).expect("stop before registration");
    }
    assert!(world.bus.subscribe(stopping, other.clone()));
    if !already_stopped {
      world.stop(3).expect("stop after registration");
    }
    world.system.run_until_idle();
    assert!(world.take_unregister_debug().is_empty());
    let later = world.subscriber(1).expect("later subscriber");
    assert!(world.bus.subscribe(later.clone(), other.clone()));
    world.stop(1).expect("stashed Register does not start a watch");
    assert!(world.bus.unsubscribe(&later, &other));
    world.system.run_until_idle();
    assert!(world.take_unregister_debug().is_empty());
    world.system.terminate();
  }
}

#[test]
fn termination_without_a_classifier_key_processes_unregister() {
  let mut world = World::new();
  let (subscriber, classifier) = world.pair(0, 1).expect("subscriber 0");
  assert!(world.bus.subscribe(subscriber, classifier));
  world.stop(0).expect("subscriber stops");
  assert_eq!(world.take_unregister_debug(), BTreeSet::from([0]));
  world.system.terminate();
}

#[test]
fn partial_unsubscribe_emits_unregister_debug_and_keeps_remaining_delivery() {
  let mut world = World::new();
  let (subscriber, first) = world.pair(0, 1).expect("subscriber 0 and classifier 1");
  let (_, second) = world.pair(0, 2).expect("subscriber 0 and classifier 2");
  assert!(world.bus.subscribe(subscriber.clone(), first.clone()));
  assert!(world.bus.subscribe(subscriber.clone(), second.clone()));
  world.system.run_until_idle();
  world.clear_debug_log();

  assert!(world.bus.unsubscribe(&subscriber, &first));
  world.system.run_until_idle();
  assert_eq!(world.take_unregister_debug(), BTreeSet::from([0]));

  let delivered = world.publish(2).expect("publish on remaining classifier 2");
  assert_eq!(delivered, BTreeSet::from([(0, String::from("noSender"))]));
  assert!(world.take_unregister_debug().is_empty());

  assert!(world.bus.unsubscribe(&subscriber, &second));
  world.system.run_until_idle();
  assert_eq!(world.take_unregister_debug(), BTreeSet::from([0]));
  world.system.terminate();
}

// #661, Pekko v2.0.0 event/EventBus.scala:332-364 and :412-414: the
// one-argument unsubscribe removes the subscriber from every classifier, sends
// one Unregister per removed pair (ActorClassificationUnsubscriber.scala:55-61),
// and leaves the other subscribers' deliveries and watches as they are.
#[test]
fn unsubscribe_all_removes_every_subscription_and_keeps_other_deliveries() {
  let mut world = World::new();
  assert!(world.subscribe(0, 1));
  assert!(world.subscribe(0, 2));
  assert!(world.subscribe(2, 1));
  world.clear_debug_log();

  world.unsubscribe_all(0);
  let unregistered = world.unregistered(0);
  assert_eq!(world.take_debug_log(), vec![unregistered.clone(), unregistered], "one Unregister per removed pair");
  let walks = world.walks();
  assert_eq!(walks[&1], vec![2]);
  assert_eq!(walks[&2], Vec::<i64>::new());

  world.stop(0).expect("subscriber 0 stops");
  assert!(world.take_debug_log().is_empty(), "the bus no longer watches subscriber 0");
  world.stop(2).expect("subscriber 2 stops");
  assert_eq!(world.take_debug_log(), vec![world.terminated(2), world.unregistered(2)]);
  assert_eq!(world.held(1), Vec::<i64>::new(), "subscriber 2 stayed watched and left on its stop");
  world.system.terminate();
}

// #661, Pekko v2.0.0 event/EventBus.scala:293-295 and
// ActorClassificationUnsubscriber.scala:35-64: removing the actor as a
// classifier takes a sequence number without a notice, so the unsubscriber
// stashes the Unregister of the same call and every later Register and
// Unregister. Watches taken before stay, so a watched subscriber still leaves on
// its stop.
#[test]
fn unsubscribe_all_of_an_actor_on_both_sides_drops_both_and_stalls_the_sequence() {
  let mut world = World::new();
  assert!(world.subscribe(0, 2));
  assert!(world.subscribe(3, 1));
  assert!(world.subscribe(2, 1));
  world.clear_debug_log();

  world.unsubscribe_all(3);
  assert!(world.take_debug_log().is_empty(), "the Unregister of subscriber 3 is stashed");
  assert_eq!(world.held(1), vec![2]);
  assert_eq!(world.held(2), Vec::<i64>::new());

  world.stop(0).expect("subscriber 0 stops");
  assert_eq!(world.take_debug_log(), vec![world.terminated(0)], "the stashed Unregister of the stop does not log");

  assert!(world.subscribe(1, 1));
  assert!(world.take_debug_log().is_empty(), "the Register is stashed");
  world.stop(1).expect("subscriber 1 stops");
  assert!(world.take_debug_log().is_empty(), "subscriber 1 was never watched");
  assert_eq!(world.held(1), vec![1, 2], "the stopped subscriber keeps its pair");
  assert!(world.unsubscribe(1, 1));
  assert!(world.take_debug_log().is_empty(), "the Unregister is stashed");
  world.system.terminate();
}

// #661: an actor the table names on neither side, and a repeated call, change
// nothing and log nothing; the sequence stays in order, so later subscriptions
// are watched again.
#[test]
fn unsubscribe_all_of_an_absent_actor_or_a_repeated_call_changes_nothing() {
  let mut world = World::new();
  world.unsubscribe_all(0);
  assert!(world.take_debug_log().is_empty());

  assert!(world.subscribe(0, 1));
  world.clear_debug_log();
  world.unsubscribe_all(0);
  assert_eq!(world.take_debug_log(), vec![world.unregistered(0)]);
  world.unsubscribe_all(0);
  assert!(world.take_debug_log().is_empty(), "a repeated call removes nothing");
  assert!(!world.unsubscribe(0, 1), "the pair is gone");
  assert!(world.take_debug_log().is_empty());

  assert!(world.subscribe(0, 1));
  assert_eq!(world.take_debug_log(), vec![world.registered(0)]);
  world.stop(0).expect("subscriber 0 stops");
  assert_eq!(world.take_debug_log(), vec![world.terminated(0), world.unregistered(0)]);
  assert_eq!(world.held(1), Vec::<i64>::new());
  world.system.terminate();
}

// #661, Pekko v2.0.0 event/EventBus.scala:288-291: removing the last pair
// leaves the classifier's empty set, so removing that classifier with the
// one-argument unsubscribe still stalls the sequence, and neither call logs an
// Unregister.
#[test]
fn removing_only_a_classifier_emits_no_unregister_log() {
  let mut world = World::new();
  assert!(world.subscribe(0, 2));
  world.clear_debug_log();
  world.unsubscribe_all(3);
  assert!(world.take_debug_log().is_empty());
  assert!(world.held(2).is_empty());
  world.system.terminate();

  let mut world = World::new();
  assert!(world.subscribe(0, 2));
  assert!(world.unsubscribe(0, 2));
  assert!(world.subscribe(1, 1));
  world.clear_debug_log();
  world.unsubscribe_all(3);
  assert!(world.take_debug_log().is_empty(), "the empty set of classifier 2 goes without an Unregister");
  assert!(world.unsubscribe(1, 1));
  assert!(world.take_debug_log().is_empty(), "the Unregister after the gap is stashed");
  world.system.terminate();
}

#[test]
fn removing_a_self_subscription_keeps_the_existing_watch() {
  let mut world = World::new();
  assert!(world.subscribe(3, 2));
  world.clear_debug_log();
  world.unsubscribe_all(3);
  assert!(world.held(2).is_empty());
  assert!(world.take_debug_log().is_empty());
  world.stop(3).expect("subscriber 3 stops");
  assert_eq!(world.take_debug_log(), vec![world.terminated(3)]);
  world.system.terminate();
}

// #2523, Pekko v2.0.0 event/EventBus.scala:319-320: while a classifier is
// subscribed to itself, subscribing another actor answers false, logs nothing,
// and delivers nothing to that actor; earlier subscribers stay, and later
// subscribers succeed once the classifier unsubscribes itself.
#[test]
fn self_subscribed_classifier_refuses_later_subscribers_until_it_unsubscribes() {
  let mut world = World::new();
  assert!(world.subscribe(0, 2));
  assert!(world.subscribe(3, 2));
  world.clear_debug_log();
  assert!(!world.subscribe(1, 2), "classifier subscribed to itself must refuse new subscribers");
  assert!(world.take_debug_log().is_empty(), "refused subscribe must log nothing");
  assert_eq!(world.walks()[&2], vec![0, 3], "earlier subscribers and self still receive events");
  assert!(world.unsubscribe(3, 2));
  assert!(world.subscribe(1, 2), "classifier accepts subscribers again after unsubscribing itself");
  assert_eq!(world.walks()[&2], vec![0, 1]);
  world.system.terminate();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_order_matches_quint_spec() {
  run_mbt_with_step(
    "actor_event_bus_order_matches_quint_spec",
    SPEC,
    "step",
    SEED,
    SAMPLES,
    STEPS,
    ActorEventBusOrderDriver::default(),
  );
}

// #2830: the contract holds wherever the subscribers live.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_order_matches_quint_spec_with_foreign_subscribers() {
  run_mbt_with_step(
    "actor_event_bus_order_matches_quint_spec_with_foreign_subscribers",
    SPEC,
    "step",
    SEED,
    SAMPLES,
    STEPS,
    ActorEventBusOrderDriver::with_placement(Placement::TwoSystems),
  );
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn quint_spec_rejects_a_bus_that_misses_the_end_of_a_foreign_subscriber() {
  assert_all_rejected([rejected_as_named(
    "a bus that misses the end of a foreign subscriber",
    ActorEventBusOrderDriver::with_placement(Placement::TwoSystemsUnheard),
    Some("stop"),
    |model, rust| rust.members.is_superset(&model.members) && rust.members != model.members,
    |observed| replay_mbt("unheard foreign end", SPEC, None, SEED, SAMPLES, STEPS, observed),
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_publish_in_subscription_order() {
  let config = Config {
    test_name: String::from("actor_event_bus_order_stepBugSubscriptionOrder"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugSubscriptionOrder")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugSubscriptionOrder",
    ActorEventBusOrderDriver::default(),
    Some("bugSubscribe"),
    |model, rust| model.before != rust.before,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_keep_the_stopped_subscriber_as_a_classifier() {
  let config = Config {
    test_name: String::from("actor_event_bus_order_stepBugStopKeepsClassifier"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugStopKeepsClassifier")),
      max_samples: Some(SAMPLES * 3),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugStopKeepsClassifier",
    ActorEventBusOrderDriver::default(),
    Some("bugStopKeepsClassifier"),
    |model, rust| model.members != rust.members,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_keep_the_watch_until_the_last_pair() {
  let config = Config {
    test_name: String::from("actor_event_bus_order_stepBugUnsubscribeKeepsWatch"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugUnsubscribeKeepsWatch")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugUnsubscribeKeepsWatch",
    ActorEventBusOrderDriver::default(),
    Some("stop"),
    |model, rust| model.members != rust.members,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_keep_the_subscriber_in_a_classifier_after_unsubscribe_all() {
  let config = Config {
    test_name: String::from("actor_event_bus_order_stepBugUnsubscribeAllKeepsClassifier"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugUnsubscribeAllKeepsClassifier")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugUnsubscribeAllKeepsClassifier",
    ActorEventBusOrderDriver::default(),
    Some("bugUnsubscribeAllKeepsClassifier"),
    |model, rust| model.members != rust.members,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_publish_from_the_subscriber() {
  let config = Config {
    test_name: String::from("actor_event_bus_order_stepBugPublishFromSubscriber"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugPublishFromSubscriber")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugPublishFromSubscriber",
    ActorEventBusOrderDriver::default(),
    Some("bugPublishFromSubscriber"),
    |model, rust| model.last_senders != rust.last_senders,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_defer_unregister_debug_until_the_last_pair() {
  let config = Config {
    test_name: String::from("actor_event_bus_order_stepBugUnsubscribeDefersDebug"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugUnsubscribeDefersDebug")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugUnsubscribeDefersDebug",
    ActorEventBusOrderDriver::default(),
    Some("bugUnsubscribeDefersDebug"),
    |model, rust| model.last_unregister_debug != rust.last_unregister_debug,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_subscribe_to_a_self_subscribed_classifier() {
  let config = Config {
    test_name: String::from("actor_event_bus_order_stepBugSubscribeSelfSubscribed"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from("stepBugSubscribeSelfSubscribed")),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugSubscribeSelfSubscribed",
    ActorEventBusOrderDriver::default(),
    Some("bugSubscribeSelfSubscribed"),
    |model, rust| model.last_subscribe_accepted != rust.last_subscribe_accepted || model.members != rust.members,
    |observed| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, observed)
      } else {
        run_test(observed, config)
      }
    },
  )]);
}
