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

//! Read models that projection streams build from what real aggregates store in memory (#952).
//!
//! The write side is an [`EventSourcedEffector`] or a [`StateSourcedEffector`] on the in-memory plugins.
//! The read side is a stream over an [`InMemoryReadJournal`].

use std::{
  collections::BTreeMap,
  fmt::Debug,
  num::NonZeroUsize,
  sync::{Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError, ClassicActorSystemProvider},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors, context::ActorContext};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_query::{
  CurrentEventsByPersistenceIdQuery, CurrentEventsByTagQuery, CurrentPersistenceIdsQuery, DurableStateChange,
  DurableStateStoreQuery, EventEnvelope, EventsByPersistenceIdQuery, EventsByTagQuery, Offset, PersistenceId,
  PersistenceIdsQuery, PortReadJournal, ReadJournalSettings,
};
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryDurableStateStore, InMemoryJournal, InMemoryReadJournal},
};
use fraktor_persistence_typed_kernel::{
  state::{StateSourcedEffector, StateSourcedEffectorConfig},
  EventAdapter, EventSourcedEffector, EventSourcedEffectorConfig, SnapshotAdapter,
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const JOURNAL: &str = "in-memory";

/// Stores events and states as text.
struct AsText;

fn text(payload: &Message) -> Result<String, ActorError> {
  payload.downcast_ref::<String>().cloned().ok_or_else(|| ActorError::message("not a text"))
}

impl EventAdapter<String> for AsText {
  fn adapt_to_journal(&self, event: &String) -> Message {
    Message::new(event.clone())
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<String>, ActorError> {
    Ok(vec![text(payload)?])
  }
}

impl SnapshotAdapter<String> for AsText {
  fn adapt_to_journal(&self, state: &String) -> Message {
    Message::new(state.clone())
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<String, ActorError> {
    text(payload)
  }
}

/// Persists events, and answers with the number of events of the aggregate.
struct Persist(Vec<String>, ActorRef<usize>);

/// Stores a state, or deletes it without one, and answers with the revision.
struct Store(Option<String>, ActorRef<u64>);

/// One actor system with the write side and the read side of the same memory.
struct App {
  kit: ActorTestKit,
  materializer: StreamMaterializer,
  states: InMemoryDurableStateStore,
  queries: PortReadJournal<InMemoryReadJournal>,
  stored: TestProbe<usize>,
  revisions: TestProbe<u64>,
}

impl App {
  fn new(name: &str) -> Self {
    let (journal, states) = (InMemoryJournal::new(), InMemoryDurableStateStore::new());
    let read_side = InMemoryReadJournal::new(&journal).with_durable_state(&states);
    let plugin = PluginSettings::new(move |_, _| {
      let journal = journal.clone();
      Ok(AsyncWriteJournal::props(move || journal.clone()))
    });
    let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, threads.clone(), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, threads, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(dispatchers)
      .with_setup(PersistenceSetup::new().with_plugin(JOURNAL, plugin).with_default_journal(JOURNAL));
    let kit = ActorTestKit::with_setup(name, setup);
    let supervisor = StreamSupervisor::start(kit.system().classic_system()).expect("supervisor");
    let settings =
      ReadJournalSettings { page_size: NonZeroUsize::new(2).expect("two"), refresh_interval: Duration::from_millis(5) };
    Self {
      materializer: StreamMaterializer::defaults().with_supervisor(&supervisor),
      states,
      queries: PortReadJournal::new(Arc::new(read_side), settings),
      stored: kit.create_test_probe(),
      revisions: kit.create_test_probe(),
      kit,
    }
  }

  /// Starts an event-sourced aggregate, which tags its events with `tags`.
  fn events(&self, id: &str, tags: &[&str]) -> ActorRef<Persist> {
    let tags: Vec<String> = tags.iter().map(|tag| (*tag).to_owned()).collect();
    let count = |count: usize, _: &String| count + 1;
    let config = EventSourcedEffectorConfig::new(id, || 0_usize, count, AsText)
      .with_tagger(move |_| tags.clone())
      .with_clock(|| 7);
    self.kit.spawn(EventSourcedEffector::behavior(config, |_, _, effector| {
      Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Persist>, Persist(events, reply_to)| {
        let handle = effector.clone();
        effector.persist_events(ctx, events, move |_, _| {
          reply_to.tell(handle.with_state(|count| *count)?);
          Ok(Behaviors::same())
        })
      }))
    }))
  }

  /// Persists `events` in one write, and waits for it.
  fn persist(&self, aggregate: &ActorRef<Persist>, events: &[&str], count: usize) {
    let events = events.iter().map(|event| (*event).to_owned()).collect();
    aggregate.tell(Persist(events, self.stored.actor_ref().clone()));
    assert_eq!(self.stored.receive_message(), count);
  }

  /// Starts a state-sourced aggregate, whose state has `tag`.
  fn state(&self, id: &str, tag: &str) -> ActorRef<Store> {
    let store = Arc::new(self.states.clone());
    let config = StateSourcedEffectorConfig::new(id, String::new, store, AsText).with_tag(tag);
    self.kit.spawn(StateSourcedEffector::behavior(config, |_, _, effector| {
      Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Store>, Store(state, reply_to)| {
        let handle = effector.clone();
        match state {
          | Some(state) => effector.persist_state(ctx, state, move |_, _| {
            reply_to.tell(handle.last_revision());
            Ok(Behaviors::same())
          }),
          | None => effector.delete_state(ctx, move |_| {
            reply_to.tell(handle.last_revision());
            Ok(Behaviors::same())
          }),
        }
      }))
    }))
  }

  fn store(&self, aggregate: &ActorRef<Store>, state: Option<&str>, revision: u64) {
    aggregate.tell(Store(state.map(str::to_owned), self.revisions.actor_ref().clone()));
    assert_eq!(self.revisions.receive_message(), revision);
  }

  fn run<T: Send + 'static>(&self, source: Source<T>) -> Arc<TestSubscriber<T>> {
    source.run_with(&TestSink::probe(), &self.materializer).expect("materialized")
  }

  fn all<T: Debug + Send + 'static>(&self, source: Source<T>) -> Vec<T> {
    self.run(source).to_strict(dilated(Duration::from_secs(10)))
  }

  /// The texts that a live query for `tag` yields.
  fn follow(&self, tag: &str, offset: Offset) -> Arc<TestSubscriber<String>> {
    self.run(texts(self.queries.events_by_tag(tag.into(), offset)))
  }
}

fn text_of(event: &EventEnvelope) -> String {
  String::from_utf8(event.event.clone()).expect("a text")
}

fn texts(events: Source<EventEnvelope>) -> Source<String> {
  events.via(Flow::from_function(|event: EventEnvelope| text_of(&event)))
}

fn expect_texts(probe: &TestSubscriber<String>, expected: &[&str]) {
  for text in expected {
    probe.expect_next((*text).to_owned());
  }
}

fn id(name: &str) -> PersistenceId {
  PersistenceId::new(name).expect("a name")
}

/// Longer than several refresh intervals.
fn quiet<T: Debug + Send + 'static>(probe: &TestSubscriber<T>) {
  thread::sleep(dilated(Duration::from_millis(60)));
  probe.expect_no_message();
}

/// `CurrentEventsByTagSpec.scala:50-85`.
#[test]
fn finite_tag_queries_yield_the_events_in_the_order_of_their_writes() {
  let app = App::new("CurrentEventsByTag");
  let (first, second) = (app.events("tagged-1", &["all", "odd"]), app.events("tagged-2", &["all"]));
  app.persist(&first, &["evt-1"], 1);
  app.persist(&first, &["evt-2", "evt-3"], 3);
  app.persist(&second, &["evt-4"], 1);
  app.persist(&first, &["evt-5"], 4);

  let all = app.all(app.queries.current_events_by_tag("all".into(), Offset::NoOffset));
  assert_eq!(all.iter().map(text_of).collect::<Vec<_>>(), ["evt-1", "evt-2", "evt-3", "evt-4", "evt-5"]);
  assert_eq!(all.iter().map(|event| event.sequence_nr).collect::<Vec<_>>(), [1, 2, 3, 1, 4]);
  assert!(all.iter().all(|event| event.timestamp_millis == 7));
  let after =
    |offset: &Offset, tag: &str| app.all(texts(app.queries.current_events_by_tag(tag.into(), offset.clone())));
  assert_eq!(after(&all[1].offset, "all"), ["evt-3", "evt-4", "evt-5"]);
  assert_eq!(after(&all[1].offset, "odd"), ["evt-3", "evt-5"]);
  assert!(after(&all[4].offset, "all").is_empty());
  assert!(after(&Offset::NoOffset, "none").is_empty());
}

/// `EventsByTagSpec.scala:145-187,208-267`.
#[test]
fn live_tag_queries_follow_the_writes_under_their_demand() {
  let app = App::new("EventsByTag");
  let (red, blue) = (app.follow("red", Offset::NoOffset), app.follow("blue", Offset::NoOffset));
  red.request(2);
  blue.request(2);
  quiet(&red);
  let both = app.events("both", &["red", "blue"]);
  app.persist(&both, &["both-1", "both-2"], 2);
  for probe in [&red, &blue] {
    expect_texts(probe, &["both-1", "both-2"]);
  }
  // Without demand the next events wait.
  let other = app.events("other", &["red"]);
  app.persist(&other, &["other-1"], 1);
  app.persist(&both, &["both-3"], 3);
  quiet(&red);
  red.request(5);
  expect_texts(&red, &["other-1", "both-3"]);
  expect_texts(blue.request(1), &["both-3"]);

  let first = app.run(app.queries.events_by_tag("red".into(), Offset::NoOffset));
  let offset = first.request(2).expect_next_pf(|event| (event.sequence_nr == 1).then(|| event.offset.clone()));
  first.cancel();
  expect_texts(app.follow("red", offset).request(1), &["both-2"]);
}

/// `EventsByPersistenceIdSpec.scala:86-167`.
#[test]
fn entity_queries_follow_one_aggregate_up_to_a_sequence_number() {
  let app = App::new("EventsByPersistenceId");
  let bounded = app.run(texts(app.queries.events_by_persistence_id(id("c"), 0, 4)));
  bounded.request(2);
  quiet(&bounded);
  let aggregate = app.events("c", &[]);
  app.persist(&aggregate, &["c-1", "c-2", "c-3"], 3);
  expect_texts(&bounded, &["c-1", "c-2"]);
  quiet(&bounded);
  app.persist(&aggregate, &["c-4", "c-5"], 5);
  expect_texts(bounded.request(5), &["c-3", "c-4"]);
  bounded.expect_complete();

  let current = app.all(app.queries.current_events_by_persistence_id(id("c"), 4, u64::MAX));
  assert_eq!(current.iter().map(text_of).collect::<Vec<_>>(), ["c-4", "c-5"]);
  assert!(current.iter().all(|event| event.timestamp_millis == 7 && matches!(event.offset, Offset::Sequence(_))));

  let names = app.run(app.queries.persistence_ids());
  names.request(5).expect_next(id("c"));
  app.persist(&app.events("a", &[]), &["a-1"], 1);
  names.expect_next(id("a"));
  assert_eq!(app.all(app.queries.current_persistence_ids()), [id("a"), id("c")]);
}

/// A read model that keeps its checkpoint next to its data.
#[derive(Clone, Default)]
struct ReadModel(Arc<Mutex<View>>);

#[derive(Default)]
struct View {
  checkpoint: Offset,
  texts: BTreeMap<String, String>,
}

impl ReadModel {
  fn checkpoint(&self) -> Offset {
    self.0.lock().expect("model").checkpoint.clone()
  }

  fn view(&self) -> Vec<(String, String)> {
    self.0.lock().expect("model").texts.clone().into_iter().collect()
  }

  fn apply(&self, offset: &Offset, change: impl FnOnce(&mut BTreeMap<String, String>)) {
    let mut view = self.0.lock().expect("model");
    assert!(view.checkpoint == Offset::NoOffset || view.checkpoint < *offset, "an element came twice");
    view.checkpoint = offset.clone();
    change(&mut view.texts);
  }

  /// Joins the events of each aggregate.
  fn join(&self, events: Source<EventEnvelope>) -> Source<u64> {
    let model = self.clone();
    events.via(Flow::from_function(move |event: EventEnvelope| {
      let name = event.persistence_id.as_str().to_owned();
      model.apply(&event.offset, |texts| texts.entry(name).or_default().push_str(&text_of(&event)));
      event.sequence_nr
    }))
  }

  /// Mirrors the state of each aggregate.
  fn mirror(&self, changes: Source<DurableStateChange>) -> Source<u64> {
    let model = self.clone();
    changes.via(Flow::from_function(move |change: DurableStateChange| {
      let name = change.persistence_id().as_str().to_owned();
      let offset = change.offset().clone();
      let (revision, value) = match change {
        | DurableStateChange::Updated { revision, value, .. } => (revision, Some(value)),
        | DurableStateChange::Deleted { revision, .. } => (revision, None),
      };
      model.apply(&offset, |texts| {
        match value {
          | Some(value) => texts.insert(name, String::from_utf8(value).expect("a text")),
          | None => texts.remove(&name),
        };
      });
      revision
    }))
  }
}

fn view(rows: &[(&str, &str)]) -> Vec<(String, String)> {
  rows.iter().map(|(name, text)| ((*name).to_owned(), (*text).to_owned())).collect()
}

#[test]
fn an_event_projection_resumes_from_its_checkpoint() {
  let app = App::new("EventProjection");
  let (order, cart) = (app.events("order", &["red"]), app.events("cart", &["blue"]));
  let invoice = app.events("invoice", &["red"]);
  app.persist(&order, &["a", "b"], 2);
  app.persist(&cart, &["x"], 1);
  app.persist(&invoice, &["p"], 1);
  let model = ReadModel::default();
  let red = |live: bool| {
    let queries = &app.queries;
    let offset = model.checkpoint();
    let events = if live {
      queries.events_by_tag("red".into(), offset)
    } else {
      queries.current_events_by_tag("red".into(), offset)
    };
    app.run(model.join(events))
  };

  // The model takes one event for each request, and stops in the middle of the first page.
  let probe = red(false);
  probe.request(1).expect_next(1);
  quiet(&probe);
  assert_eq!(model.view(), view(&[("order", "a")]));
  probe.cancel();

  // The aggregate recovers from the same journal, and goes on with its sequence numbers.
  app.kit.stop(&order);
  let order = app.events("order", &["red"]);
  app.persist(&order, &["c"], 3);
  let probe = red(false);
  probe.request(9).expect_next(2).expect_next(1).expect_next(3).expect_complete();
  assert_eq!(model.view(), view(&[("invoice", "p"), ("order", "abc")]));

  // Nothing is left, so a finite run ends at once. A live one waits for the next event.
  red(false).request(1).expect_complete();
  let probe = red(true);
  probe.request(9);
  quiet(&probe);
  app.persist(&cart, &["y"], 2);
  app.persist(&invoice, &["q"], 2);
  probe.expect_next(2);
  quiet(&probe);
  probe.cancel();
  assert_eq!(model.view(), view(&[("invoice", "pq"), ("order", "abc")]));
}

/// `PersistenceTestKitDurableStateStoreSpec.scala:58-150` below a projection.
#[test]
fn a_state_projection_mirrors_updates_and_deletions() {
  let app = App::new("StateProjection");
  let (first, second, other) = (app.state("first", "red"), app.state("second", "red"), app.state("other", "blue"));
  app.store(&first, Some("a"), 1);
  app.store(&second, Some("p"), 1);
  app.store(&other, Some("x"), 1);
  app.store(&first, Some("b"), 2);
  let model = ReadModel::default();
  let red = |live: bool| {
    let offset = model.checkpoint();
    let changes = if live { app.queries.changes("red", offset) } else { app.queries.current_changes("red", offset) };
    app.run(model.mirror(changes))
  };

  // Only the last change of an aggregate is left. A later write does not extend the finite run.
  let probe = red(false);
  probe.request(1).expect_next(1);
  app.store(&second, Some("q"), 2);
  probe.request(9).expect_next(2).expect_complete();
  assert_eq!(model.view(), view(&[("first", "b"), ("second", "p")]));

  let probe = red(true);
  probe.request(1).expect_next(2);
  app.store(&first, None, 3);
  quiet(&probe);
  assert_eq!(model.view(), view(&[("first", "b"), ("second", "q")]), "the deletion waits for demand");
  probe.request(9).expect_next(3);
  app.store(&other, None, 2);
  quiet(&probe);
  app.store(&first, Some("c"), 4);
  probe.expect_next(4);
  probe.cancel();
  assert_eq!(model.view(), view(&[("first", "c"), ("second", "q")]));
  red(false).request(1).expect_complete();
}
