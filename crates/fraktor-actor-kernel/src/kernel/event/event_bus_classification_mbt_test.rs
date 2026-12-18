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

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::{array::from_fn, mem::take};

use itf::from_str;
use serde::Deserialize;
use spin::Mutex;

use super::super::ActorEventBus;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, dead_letter::DeadLetter, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  event::{EventClass, LookupEventBus, ScanningEventBus},
  message::Message,
  sync::Arc,
  tests::ChannelBoundary,
};

pub(super) const SUBSCRIBERS: usize = 2;
pub(super) const CHANNELS: usize = 2;

#[derive(Clone, Copy, Debug)]
pub(super) enum Kind {
  Lookup,
  Scanning,
  Managed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Command {
  Subscribe(usize, usize),
  Unsubscribe(usize, usize),
  Publish(usize),
  StopSubscriber(usize),
  StopClassifier(usize),
}

impl Command {
  fn parse(action: &str) -> Self {
    let (verb, args) = action.split_once('(').expect("an action with arguments");
    let args = args.strip_suffix(')').expect("the end of the action arguments");
    let indexes: Vec<usize> = args.split(',').map(|arg| arg.trim().parse().expect("a Quint index")).collect();
    match (verb, indexes.as_slice()) {
      | ("subscribe" | "bugSubscribeReturnsTrue", &[s, c]) if s < SUBSCRIBERS && c < CHANNELS => Self::Subscribe(s, c),
      | ("unsubscribe" | "bugUnsubscribeReturnsTrue", &[s, c]) if s < SUBSCRIBERS && c < CHANNELS => {
        Self::Unsubscribe(s, c)
      },
      | ("publish" | "bugPublishDropsDelivery", &[event]) if event <= CHANNELS => Self::Publish(event),
      | ("stopSubscriber", &[s]) if s < SUBSCRIBERS => Self::StopSubscriber(s),
      | ("stopClassifier", &[c]) if c < CHANNELS => Self::StopClassifier(c),
      | other => panic!("unknown EventBus action or arguments {other:?}"),
    }
  }
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Outcome {
  pub(super) changed: bool,
  pub(super) deliveries: Vec<usize>,
  pub(super) dead_letters: Vec<usize>,
}

#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Lifecycle {
  watched: Vec<usize>,
  stopped_subscribers: Vec<usize>,
  stopped_classifiers: Vec<usize>,
}

#[derive(Clone)]
struct Event(usize);

struct Delivery {
  event: usize,
  subscriber: usize,
  dead_letter: bool,
}

type Deliveries = Arc<Mutex<Vec<Delivery>>>;

struct Recorder {
  id: usize,
  deliveries: Deliveries,
}

impl Actor for Recorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let event = message.downcast_ref::<Event>().expect("the published event").0;
    self.deliveries.lock().push(Delivery { event, subscriber: self.id, dead_letter: false });
    Ok(())
  }
}

struct Managed {
  bus: ActorEventBus<Event>,
  system: ActorSystem,
  subscribers: [ActorRef; SUBSCRIBERS],
  classifiers: [ActorRef; CHANNELS],
}

impl Managed {
  fn new(deliveries: &Deliveries) -> Self {
    let mut system = ActorSystem::new("EventBusClassification", Arc::new(ChannelBoundary::new()));
    let subscribers: [ActorRef; SUBSCRIBERS] = from_fn(|id| {
      let deliveries = Arc::clone(deliveries);
      system.actor_of(Props::new(move || Recorder { id, deliveries: Arc::clone(&deliveries) }))
    });
    let classifiers: [ActorRef; CHANNELS] = from_fn(|_| system.actor_of(Props::empty()));
    observe_dead_letters(&mut system, subscribers.clone(), Arc::clone(deliveries));
    let refs = classifiers.clone();
    let bus =
      ActorEventBus::new(system.downgrade(), system.event_stream(), "classification", false, move |event: &Event| {
        refs[event.0].clone()
      });
    system.run_until_idle();
    Self { bus, system, subscribers, classifiers }
  }

  fn apply(&mut self, command: Command) -> bool {
    let changed = match command {
      | Command::Subscribe(s, c) => self.bus.subscribe(self.subscribers[s].clone(), self.classifiers[c].clone()),
      | Command::Unsubscribe(s, c) => self.bus.unsubscribe(&self.subscribers[s], &self.classifiers[c]),
      | Command::Publish(event) => {
        self.bus.publish(&Event(event));
        false
      },
      | Command::StopSubscriber(s) => {
        self.system.stop(&self.subscribers[s]);
        false
      },
      | Command::StopClassifier(c) => {
        self.system.stop(&self.classifiers[c]);
        false
      },
    };
    self.system.run_until_idle();
    changed
  }

  fn lifecycle(&self) -> Lifecycle {
    Lifecycle {
      watched: self.bus.shared.with(|state| selected(&self.subscribers, |actor| state.watched.contains(actor))),
      stopped_subscribers: selected(&self.subscribers, |actor| self.system.is_actor_terminated(actor)),
      stopped_classifiers: selected(&self.classifiers, |actor| self.system.is_actor_terminated(actor)),
    }
  }
}

fn observe_dead_letters(system: &mut ActorSystem, subscribers: [ActorRef; SUBSCRIBERS], deliveries: Deliveries) {
  let observer = system.function_ref("classificationDeadLetters", move |_, message: Message| {
    let Some(letter) = message.downcast_ref::<DeadLetter>() else { return };
    let Some(event) = letter.message().downcast_ref::<Event>() else { return };
    let subscriber = subscribers.iter().position(|actor| actor == letter.recipient()).expect("known recipient");
    deliveries.lock().push(Delivery { event: event.0, subscriber, dead_letter: true });
  });
  assert!(system.event_stream().subscribe(Some(observer), EventClass::of::<DeadLetter>()));
}

fn selected(actors: &[ActorRef], includes: impl Fn(&ActorRef) -> bool) -> Vec<usize> {
  actors.iter().enumerate().filter(|(_, actor)| includes(actor)).map(|(id, _)| id).collect()
}

enum Bus {
  Lookup(LookupEventBus<usize, usize, usize>),
  Scanning(ScanningEventBus<usize, usize, usize>),
  Managed(Box<Managed>),
}

pub(super) struct World {
  bus: Bus,
  deliveries: Deliveries,
}

impl World {
  pub(super) fn new(kind: Kind) -> Self {
    let deliveries = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&deliveries);
    let record = move |event: &usize, s: &usize| {
      log.lock().push(Delivery { event: *event, subscriber: *s, dead_letter: false });
    };
    let bus = match kind {
      | Kind::Lookup => Bus::Lookup(LookupEventBus::new(|event| *event, record)),
      | Kind::Scanning => Bus::Scanning(ScanningEventBus::new(|c, event| c == event || *event == CHANNELS, record)),
      | Kind::Managed => Bus::Managed(Box::new(Managed::new(&deliveries))),
    };
    Self { bus, deliveries }
  }

  pub(super) fn apply(&mut self, command: Command) -> Outcome {
    let changed = match (&mut self.bus, command) {
      | (Bus::Managed(managed), command) => managed.apply(command),
      | (Bus::Lookup(bus), Command::Subscribe(s, c)) => bus.subscribe(s, c),
      | (Bus::Lookup(bus), Command::Unsubscribe(s, c)) => bus.unsubscribe(&s, &c),
      | (Bus::Scanning(bus), Command::Subscribe(s, c)) => bus.subscribe(s, c),
      | (Bus::Scanning(bus), Command::Unsubscribe(s, c)) => bus.unsubscribe(&s, &c),
      | (Bus::Lookup(bus), Command::Publish(event)) => {
        bus.publish(&event);
        false
      },
      | (Bus::Scanning(bus), Command::Publish(event)) => {
        bus.publish(&event);
        false
      },
      | (Bus::Lookup(_) | Bus::Scanning(_), Command::StopSubscriber(_) | Command::StopClassifier(_)) => {
        panic!("actor stop on an unmanaged bus: {command:?}")
      },
    };
    let mut outcome = Outcome { changed, ..Outcome::default() };
    for delivery in take(&mut *self.deliveries.lock()) {
      assert_eq!(command, Command::Publish(delivery.event), "unexpected event for subscriber {}", delivery.subscriber);
      let recipients = if delivery.dead_letter { &mut outcome.dead_letters } else { &mut outcome.deliveries };
      recipients.push(delivery.subscriber);
    }
    outcome.deliveries.sort_unstable();
    outcome.dead_letters.sort_unstable();
    outcome
  }

  fn lifecycle(&self) -> Lifecycle {
    match &self.bus {
      | Bus::Managed(managed) => managed.lifecycle(),
      | Bus::Lookup(_) | Bus::Scanning(_) => Lifecycle::default(),
    }
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  bus: Lifecycle,
  outcome: Outcome,
}

#[derive(Debug, PartialEq, Eq)]
enum Divergence {
  Outcome { step: usize, expected: Outcome, observed: Outcome },
  Lifecycle { step: usize, expected: Lifecycle, observed: Lifecycle },
}

fn replay(rows: Vec<Row>) -> Result<(), Box<Divergence>> {
  let mut rows = rows.into_iter();
  let init = rows.next().expect("the trace begins with init");
  let kind = match init.action.as_str() {
    | "initLookup" => Kind::Lookup,
    | "initScanning" => Kind::Scanning,
    | "initManaged" => Kind::Managed,
    | other => panic!("unknown EventBus init action {other}"),
  };
  let mut world = World::new(kind);
  assert!(world.deliveries.lock().is_empty());
  assert_eq!(world.lifecycle(), init.bus);
  assert_eq!(Outcome::default(), init.outcome);
  for (index, row) in rows.enumerate() {
    let step = index + 1;
    let observed = world.apply(Command::parse(&row.action));
    if observed != row.outcome {
      return Err(Box::new(Divergence::Outcome { step, expected: row.outcome, observed }));
    }
    let observed = world.lifecycle();
    if observed != row.bus {
      return Err(Box::new(Divergence::Lifecycle { step, expected: row.bus, observed }));
    }
  }
  Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Runs {
  lookup_subscriptions_test: Option<Vec<Row>>,
  scanning_subscriptions_test: Option<Vec<Row>>,
  managed_subscriptions_test: Option<Vec<Row>>,
  scanning_overlapping_matches_test: Option<Vec<Row>>,
  classifier_death_keeps_subscriptions_test: Option<Vec<Row>>,
  subscriber_death_removes_subscriptions_test: Option<Vec<Row>>,
  partial_unsubscribe_ends_watch_test: Option<Vec<Row>>,
  bug_duplicate_subscribe_returns_true_test: Option<Vec<Row>>,
  bug_missing_unsubscribe_returns_true_test: Option<Vec<Row>>,
  bug_publish_drops_delivery_test: Option<Vec<Row>>,
}

fn runs(fixture: &str, count: usize) -> Vec<(&'static str, Vec<Row>)> {
  let set: Runs = from_str(fixture).expect("decode EventBus classification traces");
  let runs: Vec<_> = [
    ("lookupSubscriptionsTest", set.lookup_subscriptions_test),
    ("scanningSubscriptionsTest", set.scanning_subscriptions_test),
    ("managedSubscriptionsTest", set.managed_subscriptions_test),
    ("scanningOverlappingMatchesTest", set.scanning_overlapping_matches_test),
    ("classifierDeathKeepsSubscriptionsTest", set.classifier_death_keeps_subscriptions_test),
    ("subscriberDeathRemovesSubscriptionsTest", set.subscriber_death_removes_subscriptions_test),
    ("partialUnsubscribeEndsWatchTest", set.partial_unsubscribe_ends_watch_test),
    ("bugDuplicateSubscribeReturnsTrueTest", set.bug_duplicate_subscribe_returns_true_test),
    ("bugMissingUnsubscribeReturnsTrueTest", set.bug_missing_unsubscribe_returns_true_test),
    ("bugPublishDropsDeliveryTest", set.bug_publish_drops_delivery_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect();
  assert_eq!(runs.len(), count);
  runs
}

#[test]
fn event_bus_classification_replays_the_quint_runs() {
  let fixture = include_str!("../../../../fraktor-actor/tests/event_bus_classification_traces.json");
  for (name, rows) in runs(fixture, 7) {
    assert_eq!(replay(rows), Ok(()), "{name}");
  }
}

#[test]
fn event_bus_classification_rejects_the_quint_mutants() {
  let true_reply = || Outcome { changed: true, ..Outcome::default() };
  let delivery = || Outcome { deliveries: vec![0], ..Outcome::default() };
  let controls = [
    (
      include_str!("../../../../fraktor-actor/tests/event_bus_classification_duplicate_subscribe_succeeds_traces.json"),
      3,
      Divergence::Outcome { step: 4, expected: true_reply(), observed: Outcome::default() },
    ),
    (
      include_str!("../../../../fraktor-actor/tests/event_bus_classification_missing_unsubscribe_succeeds_traces.json"),
      3,
      Divergence::Outcome { step: 2, expected: true_reply(), observed: Outcome::default() },
    ),
    (
      include_str!(
        "../../../../fraktor-actor/tests/event_bus_classification_unsubscribe_removes_other_channels_traces.json"
      ),
      3,
      Divergence::Outcome { step: 12, expected: Outcome::default(), observed: delivery() },
    ),
    (
      include_str!(
        "../../../../fraktor-actor/tests/event_bus_classification_classifier_death_removes_pairs_traces.json"
      ),
      1,
      Divergence::Outcome { step: 4, expected: Outcome::default(), observed: delivery() },
    ),
    (
      include_str!("../../../../fraktor-actor/tests/event_bus_classification_subscriber_death_keeps_pairs_traces.json"),
      1,
      Divergence::Outcome {
        step: 5,
        expected: Outcome { deliveries: vec![1], dead_letters: vec![0], ..Outcome::default() },
        observed: Outcome { deliveries: vec![1], ..Outcome::default() },
      },
    ),
    (
      include_str!(
        "../../../../fraktor-actor/tests/event_bus_classification_partial_unsubscribe_keeps_watch_traces.json"
      ),
      1,
      Divergence::Lifecycle {
        step: 3,
        expected: Lifecycle { watched: vec![0], ..Lifecycle::default() },
        observed: Lifecycle::default(),
      },
    ),
    (
      include_str!(
        "../../../../fraktor-actor/tests/event_bus_classification_bug_duplicate_subscribe_returns_true_traces.json"
      ),
      1,
      Divergence::Outcome { step: 2, expected: true_reply(), observed: Outcome::default() },
    ),
    (
      include_str!(
        "../../../../fraktor-actor/tests/event_bus_classification_bug_missing_unsubscribe_returns_true_traces.json"
      ),
      1,
      Divergence::Outcome { step: 1, expected: true_reply(), observed: Outcome::default() },
    ),
    (
      include_str!("../../../../fraktor-actor/tests/event_bus_classification_bug_publish_drops_delivery_traces.json"),
      1,
      Divergence::Outcome { step: 2, expected: Outcome::default(), observed: delivery() },
    ),
  ];
  for (fixture, count, expected) in controls {
    for (name, rows) in runs(fixture, count) {
      let actual = replay(rows).expect_err("the mutated trace must diverge");
      assert_eq!(*actual, expected, "{name}");
    }
  }
}
