// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `EventSourcedBehaviorRetentionSpec.scala:36-628` over the journal and the snapshot store of the
//! persistence test kit.

use std::{
  borrow::Cow,
  fmt::Debug,
  ops::Range,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
    SerializerWithStringManifest,
  },
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;
use fraktor_persistence_testkit::kit::PersistenceTestKitPlugin;
use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{DeletionTarget, EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_typed::{
  actor_test_kit::{ActorTestKit, TestKitCommand},
  test_probe::TestProbe,
};
use serde::{Deserialize, Serialize};

#[derive(Clone)]
enum Command {
  Increment,
  IncrementWithPersistAll(usize),
  GetValue(ActorRef<State>),
  StopIt,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct Incremented(u64);

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct State {
  value: u64,
  history: Vec<u64>,
}

/// The state after one increment for each number in `history`, which starts at 0.
fn state(history: Range<u64>) -> State {
  State { value: history.end, history: history.collect() }
}

/// Stands for the serializer behind the `CborSerializable` marker of the events and the states. It names
/// their types itself, as `JacksonSerializer` does (`JacksonSerializer.scala:230-234`).
struct JsonSerializer;

const EVENT_MANIFEST: &str = "example.Incremented";
const STATE_MANIFEST: &str = "example.State";

fn refused(cause: impl ToString) -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, cause.to_string())
}

impl Serializer for JsonSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9_470)
  }

  fn class_name(&self) -> &str {
    "example.JsonSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    if let Some(event) = message.downcast_ref::<Incremented>() {
      serde_json::to_vec(event).map_err(refused)
    } else if let Some(state) = message.downcast_ref::<State>() {
      serde_json::to_vec(state).map_err(refused)
    } else {
      Err(refused("neither an event nor a state"))
    }
  }

  fn deserialize_binary(
    &self,
    _: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(refused("the bytes need a string manifest"))
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }
}

impl SerializerWithStringManifest for JsonSerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    Cow::Borrowed(if message.is::<Incremented>() { EVENT_MANIFEST } else { STATE_MANIFEST })
  }

  fn deserialize_binary_with_manifest(
    &self,
    bytes: &[u8],
    manifest: &str,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    match manifest {
      | EVENT_MANIFEST => serde_json::from_slice::<Incremented>(bytes).map(Message::new).map_err(refused),
      | STATE_MANIFEST => serde_json::from_slice::<State>(bytes).map(Message::new).map_err(refused),
      | _ => Err(refused(format!("unknown manifest [{manifest}]"))),
    }
  }
}

/// Where a counter reports what happens to it.
#[derive(Default)]
struct Probes {
  events: Option<ActorRef<(State, Incremented)>>,
  snapshots: Option<ActorRef<EventSourcedSignal>>,
  /// Takes the results of deleted snapshots, which go to `snapshots` without it.
  deleted_snapshots: Option<ActorRef<EventSourcedSignal>>,
  /// Takes every other signal but `RecoveryCompleted`.
  other_signals: Option<ActorRef<EventSourcedSignal>>,
}

type Counter = EventSourcedBehavior<Command, Incremented, State>;

fn counter(persistence_id: &str, probes: Probes) -> Counter {
  let Probes { events, snapshots, deleted_snapshots, other_signals } = probes;
  let deleted_snapshots = deleted_snapshots.or_else(|| snapshots.clone());
  EventSourcedBehavior::new(
    persistence_id,
    state(0..0),
    |state: &State, command: &Command| -> Effect<Incremented, State> {
      match command {
        | Command::Increment => Effect::persist(Incremented(1)).into(),
        | Command::IncrementWithPersistAll(count) => Effect::persist_all(vec![Incremented(1); *count]).into(),
        | Command::GetValue(reply_to) => {
          reply_to.tell(state.clone());
          Effect::none().into()
        },
        | Command::StopIt => Effect::none().then_stop().into(),
      }
    },
    move |mut state: State, event: &Incremented| {
      if let Some(probe) = &events {
        probe.tell((state.clone(), event.clone()));
      }
      state.history.push(state.value);
      state.value += event.0;
      state
    },
  )
  .receive_signal(move |_, signal, _| {
    let EffectorSignal::Persistence(signal) = signal else { return Ok(false) };
    let probe = match signal {
      | EventSourcedSignal::RecoveryCompleted => &None,
      | EventSourcedSignal::SnapshotCompleted(_) | EventSourcedSignal::SnapshotFailed { .. } => &snapshots,
      | EventSourcedSignal::DeleteSnapshotsCompleted(_) | EventSourcedSignal::DeleteSnapshotsFailed { .. } => {
        &deleted_snapshots
      },
      | _ => &other_signals,
    };
    if let Some(probe) = probe {
      probe.tell(signal.clone());
    }
    Ok(true)
  })
}

fn snapshot_every(number_of_events: u64, keep_n_snapshots: u64) -> RetentionCriteria {
  RetentionCriteria::snapshot_every(number_of_events, keep_n_snapshots, false).expect("valid criteria")
}

fn snapshot_every_and_delete_events(number_of_events: u64, keep_n_snapshots: u64) -> RetentionCriteria {
  RetentionCriteria::snapshot_every(number_of_events, keep_n_snapshots, true).expect("valid criteria")
}

struct Spec {
  kit: ActorTestKit<TestKitCommand>,
  persistence_id: String,
}

impl Spec {
  fn new() -> Self {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    let serialization = SerializationSetup::new(|cx| {
      let event = cx.types().register::<Incremented>(EVENT_MANIFEST);
      let state = cx.types().register::<State>(STATE_MANIFEST);
      vec![SerializerDetails::new("json", Arc::new(JsonSerializer), vec![event, state])]
    });
    let setup =
      ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup()).with_setup(serialization);
    let persistence_id = format!("c{}", NEXT_ID.fetch_add(1, Ordering::Relaxed));
    Self { kit: ActorTestKit::with_setup("EventSourcedBehaviorRetentionSpec", setup), persistence_id }
  }

  fn probe<M: Send + Debug + 'static>(&self) -> TestProbe<M> {
    self.kit.create_test_probe()
  }

  fn spawn(&self, probes: Probes, configure: impl FnOnce(Counter) -> Counter) -> ActorRef<Command> {
    self.kit.spawn(configure(counter(&self.persistence_id, probes)).into_behavior())
  }

  fn expect_state(&self, counter: &ActorRef<Command>, expected: State) {
    let replies = self.probe();
    counter.tell(Command::GetValue(replies.actor_ref().clone()));
    replies.expect_message(expected);
  }

  fn stop(&self, counter: &ActorRef<Command>) {
    counter.tell(Command::StopIt);
    self.probe::<()>().expect_terminated(counter);
  }
}

fn increment(counter: &ActorRef<Command>, times: usize) {
  for _ in 0..times {
    counter.tell(Command::Increment);
  }
}

fn expect_snapshot_completed(probe: &TestProbe<EventSourcedSignal>, sequence_nr: u64) {
  match probe.receive_message() {
    | EventSourcedSignal::SnapshotCompleted(metadata) => assert_eq!(metadata.sequence_nr, sequence_nr),
    | signal => panic!("expected a snapshot at {sequence_nr}, found {signal:?}"),
  }
}

fn expect_delete_snapshot_completed(probe: &TestProbe<EventSourcedSignal>, max_sequence_nr: u64) {
  let criteria = DeletionTarget::Criteria(SnapshotSelectionCriteria::LATEST.limit(max_sequence_nr));
  match probe.receive_message() {
    | EventSourcedSignal::DeleteSnapshotsCompleted(target) => assert_eq!(target, criteria),
    | signal => panic!("expected deleted snapshots up to {max_sequence_nr}, found {signal:?}"),
  }
}

fn expect_delete_events_completed(probe: &TestProbe<EventSourcedSignal>, expected: u64) {
  match probe.receive_message() {
    | EventSourcedSignal::DeleteEventsCompleted { to_sequence_nr } => assert_eq!(to_sequence_nr, expected),
    | signal => panic!("expected deleted events up to {expected}, found {signal:?}"),
  }
}

fn expect_no_deletion(events: &TestProbe<EventSourcedSignal>, snapshots: &TestProbe<EventSourcedSignal>) {
  events.within_max(Duration::from_secs(3), || {
    events.expect_no_message();
    snapshots.expect_no_message();
  });
}

/// `EventSourcedBehaviorRetentionSpec.scala:142-180`.
#[test]
fn snapshot_every_n_sequence_nrs() {
  let spec = Spec::new();
  let retention = |counter: Counter| counter.with_retention(snapshot_every(2, 2));
  let first = spec.spawn(Probes::default(), retention);
  increment(&first, 1);
  spec.expect_state(&first, state(0..1));
  spec.stop(&first);

  // No snapshot should have happened.
  let (events, snapshots) = (spec.probe(), spec.probe());
  let probes = Probes {
    events: Some(events.actor_ref().clone()),
    snapshots: Some(snapshots.actor_ref().clone()),
    ..Probes::default()
  };
  let second = spec.spawn(probes, retention);
  events.expect_message((state(0..0), Incremented(1)));
  increment(&second, 1);
  expect_snapshot_completed(&snapshots, 2);
  spec.stop(&second);

  let events = spec.probe::<(State, Incremented)>();
  let third = spec.spawn(Probes { events: Some(events.actor_ref().clone()), ..Probes::default() }, retention);
  // This time there is a snapshot, so there are no events to replay.
  events.expect_no_message();
  spec.expect_state(&third, state(0..2));
}

/// `EventSourcedBehaviorRetentionSpec.scala:182-209`.
#[test]
fn snapshot_every_n_sequence_nrs_when_persisting_multiple_events() {
  let spec = Spec::new();
  let retention = |counter: Counter| counter.with_retention(snapshot_every(2, 2));
  let snapshots = spec.probe();
  let first = spec.spawn(Probes { snapshots: Some(snapshots.actor_ref().clone()), ..Probes::default() }, retention);
  first.tell(Command::IncrementWithPersistAll(3));
  spec.expect_state(&first, state(0..3));
  // The snapshot is at 3 because the events are persisted together.
  expect_snapshot_completed(&snapshots, 3);
  spec.stop(&first);

  let events = spec.probe::<(State, Incremented)>();
  let second = spec.spawn(Probes { events: Some(events.actor_ref().clone()), ..Probes::default() }, retention);
  events.expect_no_message();
  spec.expect_state(&second, state(0..3));
}

/// `EventSourcedBehaviorRetentionSpec.scala:211-239`.
#[test]
fn snapshot_via_predicate() {
  let spec = Spec::new();
  let snapshots = spec.probe();
  let probes = Probes { snapshots: Some(snapshots.actor_ref().clone()), ..Probes::default() };
  let first = spec.spawn(probes, |counter| counter.snapshot_when(|_, _, _| true));
  increment(&first, 1);
  expect_snapshot_completed(&snapshots, 1);
  spec.expect_state(&first, state(0..1));
  spec.stop(&first);

  let events = spec.probe::<(State, Incremented)>();
  let second = spec.spawn(Probes { events: Some(events.actor_ref().clone()), ..Probes::default() }, |counter| counter);
  // The state comes from the snapshot, without a replayed event.
  events.expect_no_message();
  increment(&second, 1);
  spec.expect_state(&second, state(0..2));
}

/// `EventSourcedBehaviorRetentionSpec.scala:241-268`.
#[test]
fn check_all_events_for_snapshot_in_persist_all() {
  let spec = Spec::new();
  let snapshots = spec.probe();
  let probes = Probes { snapshots: Some(snapshots.actor_ref().clone()), ..Probes::default() };
  let first = spec.spawn(probes, |counter| counter.snapshot_when(|state, _, _| state.value == 2));
  first.tell(Command::IncrementWithPersistAll(3));
  spec.expect_state(&first, state(0..3));
  expect_snapshot_completed(&snapshots, 3);
  spec.stop(&first);

  let events = spec.probe::<(State, Incremented)>();
  let second = spec.spawn(Probes { events: Some(events.actor_ref().clone()), ..Probes::default() }, |counter| counter);
  // The event in the middle caused a snapshot of all three.
  events.expect_no_message();
  spec.expect_state(&second, state(0..3));
}

/// `EventSourcedBehaviorRetentionSpec.scala:270-307`.
#[test]
fn delete_snapshots_automatically_based_on_criteria() {
  let spec = Spec::new();
  let snapshots = spec.probe();
  let probes = Probes { snapshots: Some(snapshots.actor_ref().clone()), ..Probes::default() };
  let counter = spec.spawn(probes, |counter| counter.with_retention(snapshot_every(3, 2)));

  increment(&counter, 10);
  spec.expect_state(&counter, state(0..10));
  expect_snapshot_completed(&snapshots, 3);
  expect_snapshot_completed(&snapshots, 6);
  expect_snapshot_completed(&snapshots, 9);
  expect_delete_snapshot_completed(&snapshots, 3);

  for (times, value, saved, deleted) in [(3, 13, 12, 6), (3, 16, 15, 9), (4, 20, 18, 12)] {
    increment(&counter, times);
    spec.expect_state(&counter, state(0..value));
    expect_snapshot_completed(&snapshots, saved);
    expect_delete_snapshot_completed(&snapshots, deleted);
  }
  snapshots.expect_no_message();
}

/// `EventSourcedBehaviorRetentionSpec.scala:309-361`.
#[test]
fn optionally_delete_both_old_events_and_snapshots() {
  let spec = Spec::new();
  let (snapshots, events) = (spec.probe(), spec.probe());
  let probes = Probes {
    snapshots: Some(snapshots.actor_ref().clone()),
    other_signals: Some(events.actor_ref().clone()),
    ..Probes::default()
  };
  let counter = spec.spawn(probes, |counter| counter.with_retention(snapshot_every_and_delete_events(3, 2)));

  increment(&counter, 10);
  spec.expect_state(&counter, state(0..10));
  expect_snapshot_completed(&snapshots, 3);
  expect_snapshot_completed(&snapshots, 6);
  expect_snapshot_completed(&snapshots, 9);
  expect_delete_events_completed(&events, 3);
  // The snapshot at the last deleted event stays: only from there can the later events be replayed.
  expect_delete_snapshot_completed(&snapshots, 2);

  // One period at a time, because the order of the signals of several periods is not fixed.
  for (times, saved, events_deleted, snapshots_deleted) in [(2, 12, 6, 5), (4, 15, 9, 8), (3, 18, 12, 11)] {
    increment(&counter, times);
    expect_snapshot_completed(&snapshots, saved);
    expect_delete_events_completed(&events, events_deleted);
    expect_delete_snapshot_completed(&snapshots, snapshots_deleted);
  }
  events.expect_no_message();
  snapshots.expect_no_message();
}

/// `EventSourcedBehaviorRetentionSpec.scala:363-402`.
#[test]
fn combine_snapshot_when_and_retention_criteria() {
  let spec = Spec::new();
  let (snapshots, events) = (spec.probe(), spec.probe());
  let probes = Probes {
    snapshots: Some(snapshots.actor_ref().clone()),
    other_signals: Some(events.actor_ref().clone()),
    ..Probes::default()
  };
  let counter = spec.spawn(probes, |counter| {
    counter
      .snapshot_when(|_, _, sequence_nr| sequence_nr == 3 || sequence_nr == 13)
      .with_retention(snapshot_every(5, 1))
  });

  increment(&counter, 3);
  spec.expect_state(&counter, state(0..3));
  expect_snapshot_completed(&snapshots, 3);
  events.expect_no_message();

  increment(&counter, 7); // 4 to 10
  expect_snapshot_completed(&snapshots, 5);
  expect_snapshot_completed(&snapshots, 10);
  expect_delete_snapshot_completed(&snapshots, 5);

  increment(&counter, 3); // 11 to 13
  expect_snapshot_completed(&snapshots, 13);
  // The predicate deletes nothing.
  expect_no_deletion(&events, &snapshots);

  increment(&counter, 3); // 14 to 16
  spec.expect_state(&counter, state(0..16));
  expect_snapshot_completed(&snapshots, 15);
  expect_delete_snapshot_completed(&snapshots, 10);
  expect_no_deletion(&events, &snapshots);
}

/// `EventSourcedBehaviorRetentionSpec.scala:404-477`.
#[test]
fn combine_snapshot_when_and_retention_criteria_with_delete_events_on_snapshot() {
  let spec = Spec::new();
  let (snapshots, events) = (spec.probe(), spec.probe());
  let probes = Probes {
    snapshots: Some(snapshots.actor_ref().clone()),
    other_signals: Some(events.actor_ref().clone()),
    ..Probes::default()
  };
  let counter = spec.spawn(probes, |counter| {
    counter
      .snapshot_when(|_, _, sequence_nr| sequence_nr == 3 || sequence_nr == 13)
      .with_retention(snapshot_every_and_delete_events(2, 3))
  });

  increment(&counter, 3);
  spec.expect_state(&counter, state(0..3));
  expect_snapshot_completed(&snapshots, 2); // The criteria.
  expect_snapshot_completed(&snapshots, 3); // The predicate, which deletes nothing.
  expect_no_deletion(&events, &snapshots);

  increment(&counter, 1);
  expect_snapshot_completed(&snapshots, 4);
  increment(&counter, 2);
  expect_snapshot_completed(&snapshots, 6);

  for (saved, events_deleted, snapshots_deleted) in [(8, 2, 1), (10, 4, 3), (12, 6, 5)] {
    increment(&counter, 2);
    expect_snapshot_completed(&snapshots, saved);
    expect_delete_events_completed(&events, events_deleted);
    expect_delete_snapshot_completed(&snapshots, snapshots_deleted);
  }

  increment(&counter, 1);
  expect_snapshot_completed(&snapshots, 13); // The predicate.
  expect_no_deletion(&events, &snapshots);

  for (times, saved, events_deleted, snapshots_deleted) in [(1, 14, 8, 7), (2, 16, 10, 9)] {
    increment(&counter, times);
    expect_snapshot_completed(&snapshots, saved);
    expect_delete_events_completed(&events, events_deleted);
    expect_delete_snapshot_completed(&snapshots, snapshots_deleted);
  }
  expect_no_deletion(&events, &snapshots);
}

/// `EventSourcedBehaviorRetentionSpec.scala:479-531`.
#[test]
fn snapshot_every_event() {
  let spec = Spec::new();
  let (snapshots, deleted) = (spec.probe(), spec.probe());
  let probes = Probes {
    snapshots: Some(snapshots.actor_ref().clone()),
    deleted_snapshots: Some(deleted.actor_ref().clone()),
    ..Probes::default()
  };
  let counter = spec.spawn(probes, |counter| counter.with_retention(snapshot_every(1, 3)));

  increment(&counter, 4);
  spec.expect_state(&counter, state(0..4));
  for sequence_nr in 1..=4 {
    expect_snapshot_completed(&snapshots, sequence_nr);
  }
  expect_delete_snapshot_completed(&deleted, 1);

  for sequence_nr in 5..=10 {
    increment(&counter, 1);
    expect_snapshot_completed(&snapshots, sequence_nr);
    expect_delete_snapshot_completed(&deleted, sequence_nr - 3);
  }
  spec.expect_state(&counter, state(0..10));
}

/// `EventSourcedBehaviorRetentionSpec.scala:533-582`.
#[test]
fn snapshot_every_event_with_delete_events_on_snapshot() {
  let spec = Spec::new();
  let (snapshots, events) = (spec.probe(), spec.probe());
  let probes = Probes {
    snapshots: Some(snapshots.actor_ref().clone()),
    other_signals: Some(events.actor_ref().clone()),
    ..Probes::default()
  };
  let counter = spec.spawn(probes, |counter| counter.with_retention(snapshot_every_and_delete_events(1, 3)));

  increment(&counter, 4);
  for sequence_nr in 1..=4 {
    expect_snapshot_completed(&snapshots, sequence_nr);
  }
  // No snapshot is older than the first event.
  expect_delete_events_completed(&events, 1);

  for sequence_nr in 5..=10 {
    increment(&counter, 1);
    expect_snapshot_completed(&snapshots, sequence_nr);
    expect_delete_events_completed(&events, sequence_nr - 3);
    expect_delete_snapshot_completed(&snapshots, sequence_nr - 4);
  }
}

/// `EventSourcedBehaviorRetentionSpec.scala:584-626`.
#[test]
fn snapshot_on_recovery_if_expected_snapshot_is_missing() {
  let spec = Spec::new();
  let retention = |counter: Counter| counter.with_retention(snapshot_every(5, 1));
  let snapshots = spec.probe();
  let probes = || Probes { snapshots: Some(snapshots.actor_ref().clone()), ..Probes::default() };

  let without_retention = spec.spawn(probes(), |counter| counter);
  increment(&without_retention, 5);
  snapshots.expect_no_message();
  spec.stop(&without_retention);

  let replies = spec.probe();
  let recovered = spec.spawn(probes(), retention);
  recovered.tell(Command::GetValue(replies.actor_ref().clone()));
  expect_snapshot_completed(&snapshots, 5);
  replies.expect_message(state(0..5));
  spec.stop(&recovered);

  let again = spec.spawn(probes(), retention);
  again.tell(Command::GetValue(replies.actor_ref().clone()));
  snapshots.expect_no_message();
  replies.expect_message(state(0..5));
}
