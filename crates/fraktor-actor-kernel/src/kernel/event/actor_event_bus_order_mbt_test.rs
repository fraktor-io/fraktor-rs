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
//! - `unsubscribe(s, c)` and `bugUnsubscribeKeepsWatch(s, c)`: `unsubscribe` of
//!   subscriber `s` from classifier `c`.
//! - `stop(s)` and `bugStopKeepsClassifier(s)`: the system stops subscriber `s`
//!   and runs until idle, so the bus's termination callback sees it.
//!
//! The compared state is read from the bus's table after each step:
//! `members` holds `(c, s)` for each subscriber `s` the set of classifier `c`
//! holds and `before` holds `(c, x, y)` when the set puts `x` before `y`. Each
//! step also publishes one event to each classifier and fails unless the
//! running subscribers of the set receive it in the set's order; a stopped
//! subscriber the set still holds (#1641) gets it as a dead letter.
//!
//! The negative controls replay the spec's broken steps. `bugSubscribe`
//! appends in subscription order (#1554); the bus keeps the order, so the
//! replay stops on `before`. `bugStopKeepsClassifier` keeps the set of a
//! stopped subscriber as a classifier (#1596); the bus drops it, so the replay
//! stops on `members`. `bugUnsubscribeKeepsWatch` keeps the watch until the
//! last pair goes (#1641); the bus unwatches at the first removed pair, so a
//! later `stop` keeps the subscriber's other pairs and the replay stops on
//! `members`.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  format,
  string::String,
  vec,
  vec::Vec,
};
use core::cmp::Ordering;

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
  message::Message,
  sync::Arc,
  tests::{assert_all_rejected, pick_i64, rejected_as_named, run_mbt_with_step, ChannelBoundary},
};

use core::mem;
use std::io;
const SPEC: &str = "../../crates/fraktor-actor/specs/actor_event_bus_order.qnt";
const SEED: &str = "0x1554";
const SAMPLES: usize = 60;
const STEPS: usize = 10;
const CLASSIFIERS: [i64; 2] = [1, 2];
const NAMES: [&str; 4] = ["a", "b", "c", "d"];

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ActorEventBusOrderState {
  members: BTreeSet<(i64, i64)>,
  before: BTreeSet<(i64, i64, i64)>,
  #[serde(rename = "lastSenders")]
  last_senders: BTreeSet<(i64, String)>,
}

/// Each subscriber's rank with the sender its event carried.
type SenderLog = Arc<Mutex<Vec<(i64, Option<ActorRef>)>>>;

struct World {
  system: ActorSystem,
  bus: ActorEventBus<i64>,
  classifiers: Vec<ActorRef>,
  subscribers: Vec<ActorRef>,
  received: Arc<Mutex<Vec<i64>>>,
  senders: SenderLog,
}

impl World {
  fn new() -> Self {
    let mut system = ActorSystem::new("ActorEventBusOrderMbt", Arc::new(ChannelBoundary::new()));
    let received = Arc::new(Mutex::new(Vec::new()));
    let senders = Arc::new(Mutex::new(Vec::new()));
    let mut subscribers: Vec<ActorRef> = NAMES
      .iter()
      .enumerate()
      .rev()
      .map(|(rank, name)| {
        let received = Arc::clone(&received);
        let senders = Arc::clone(&senders);
        system.function_ref(name, move |sender: Option<&ActorRef>, message: Message| {
          if message.is::<i64>() {
            received.lock().push(rank as i64);
            senders.lock().push((rank as i64, sender.cloned()));
          }
        })
      })
      .collect();
    subscribers.reverse();
    let classifiers = vec![system.function_ref("classifier1", |_, _| {}), subscribers[3].clone()];
    let bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "ActorEventBusOrderMbt.Bus", false, {
      let classifiers = classifiers.clone();
      move |event: &i64| classifiers[(*event - 1) as usize].clone()
    });
    Self { system, bus, classifiers, subscribers, received, senders }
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

  fn stop(&mut self, s: i64) -> Result {
    let subscriber = self.subscriber(s)?;
    self.system.stop(&subscriber);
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
    let mut tables = BTreeMap::new();
    for (index, c) in CLASSIFIERS.iter().enumerate() {
      let held = self.bus.subscriptions.subscribers_of(&self.classifiers[index]);
      let mut ranks = Vec::new();
      let mut running = Vec::new();
      for subscriber in &held {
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
  world: Option<World>,
  walks: BTreeMap<i64, Vec<i64>>,
  last_senders: BTreeSet<(i64, String)>,
}

impl ActorEventBusOrderDriver {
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
    Ok(Self { members, before, last_senders: driver.last_senders.clone() })
  }
}

impl Driver for ActorEventBusOrderDriver {
  type State = ActorEventBusOrderState;

  fn step(&mut self, step: &Step) -> Result {
    self.last_senders.clear();
    match step.action_taken.as_str() {
      | "init" => {
        if let Some(old) = self.world.replace(World::new()) {
          old.system.terminate();
        }
      },
      | "subscribe" | "bugSubscribe" => {
        let world = self.world()?;
        let (subscriber, classifier) = world.pair(pick_i64(step, "s")?, pick_i64(step, "c")?)?;
        world.bus.subscribe(subscriber, classifier);
      },
      | "unsubscribe" | "bugUnsubscribeKeepsWatch" => {
        let world = self.world()?;
        let (subscriber, classifier) = world.pair(pick_i64(step, "s")?, pick_i64(step, "c")?)?;
        world.bus.unsubscribe(&subscriber, &classifier);
      },
      | "stop" | "bugStopKeepsClassifier" => self.world()?.stop(pick_i64(step, "s")?)?,
      | "publish" | "bugPublishFromSubscriber" => self.last_senders = self.world()?.publish(pick_i64(step, "c")?)?,
      | other => return Err(io::Error::other(format!("unexpected actor event bus order action `{other}`")).into()),
    }
    self.walks = self.world()?.tables()?;
    Ok(())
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
  assert!(!world.bus.subscribe(world.subscribers[0].clone(), classifier.clone()), "a held pair is not added twice");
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
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_order_matches_quint_spec() {
  run_mbt_with_step(
    "actor_event_bus_order_matches_quint_spec",
    SPEC,
    "stepMbt",
    SEED,
    SAMPLES,
    STEPS,
    ActorEventBusOrderDriver::default(),
  );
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
    |observed| run_test(observed, config),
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
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  assert_all_rejected([rejected_as_named(
    "stepBugStopKeepsClassifier",
    ActorEventBusOrderDriver::default(),
    Some("bugStopKeepsClassifier"),
    |model, rust| model.members != rust.members,
    |observed| run_test(observed, config),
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
    |observed| run_test(observed, config),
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
    |observed| run_test(observed, config),
  )]);
}
