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

//! `EventSourcedEventAdapterSpec.scala:42-225` over the journal of the persistence test kit.
//!
//! The last three cases (lines 183-251) read the events back with the read journal of the test kit, which
//! does not exist here yet, so they do not count as ported. `adapt_events` and
//! `adapter_multiple_events_with_persist_all` cover the first two of them, and ask the journal actor
//! instead. "adapt and tag events" also checks a `TimestampOffset`, and has no test.

mod event_sourced_behavior {
  mod json_serialization;

  pub(crate) use json_serialization::json_serialization;
}

use std::iter::from_fn;

use event_sourced_behavior::json_serialization;
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
};
use fraktor_persistence_kernel::{
  extension::Persistence,
  journal::protocol::{ReplayMessages, ReplayResponse},
};
use fraktor_persistence_testkit::kit::PersistenceTestKitPlugin;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  EventAdapter,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::{Deserialize, Serialize};

const PERSISTENCE_ID: &str = "c1";

#[derive(Clone, Deserialize, Serialize)]
struct Wrapper(String);

fn stored<T: Clone + 'static>(payload: &Message) -> Result<T, ActorError> {
  let unexpected = || ActorError::message(format!("unexpected [{}]", payload.payload_type_name()));
  payload.downcast_ref::<T>().cloned().ok_or_else(unexpected)
}

fn upper_case(event: &str) -> Message {
  Message::new(event.to_uppercase())
}

/// `EventSourcedEventAdapterSpec.scala:45-49`.
struct WrapperEventAdapter;

impl EventAdapter<String> for WrapperEventAdapter {
  fn adapt_to_journal(&self, event: &String) -> Message {
    Message::new(Wrapper(format!("<{event}")))
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<String>, ActorError> {
    let Wrapper(event) = stored(payload)?;
    Ok(vec![event + ">"])
  }
}

/// `EventSourcedEventAdapterSpec.scala:51-60`.
struct FilterEventAdapter;

impl EventAdapter<String> for FilterEventAdapter {
  fn adapt_to_journal(&self, event: &String) -> Message {
    upper_case(event)
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<String>, ActorError> {
    let event: String = stored(payload)?;
    Ok(if event == "B" { Vec::new() } else { vec![event] })
  }
}

/// `EventSourcedEventAdapterSpec.scala:62-70`.
struct SplitEventAdapter;

impl EventAdapter<String> for SplitEventAdapter {
  fn adapt_to_journal(&self, event: &String) -> Message {
    upper_case(event)
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<String>, ActorError> {
    let event: String = stored(payload)?;
    Ok(event.chars().map(|part| format!("<{part}>")).collect())
  }
}

/// `EventSourcedEventAdapterSpec.scala:72-80`.
struct EventAdapterWithManifest;

impl EventAdapter<String> for EventAdapterWithManifest {
  fn adapt_to_journal(&self, event: &String) -> Message {
    upper_case(event)
  }

  fn manifest(&self, event: &String) -> String {
    event.len().to_string()
  }

  fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<String>, ActorError> {
    let event: String = stored(payload)?;
    Ok(vec![event + manifest])
  }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct Incremented(u64);

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct GenericWrapper<T>(T);

/// `EventSourcedEventAdapterSpec.scala:83-88`.
struct GenericWrapperEventAdapter;

impl<T: Clone + Send + Sync + 'static> EventAdapter<T> for GenericWrapperEventAdapter {
  fn adapt_to_journal(&self, event: &T) -> Message {
    Message::new(GenericWrapper(event.clone()))
  }

  fn adapt_from_journal(&self, payload: &Message, _: &str) -> Result<Vec<T>, ActorError> {
    let GenericWrapper(event) = stored(payload)?;
    Ok(vec![event])
  }
}

fn test_kit() -> ActorTestKit {
  let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup()).with_setup(
    json_serialization::<Wrapper, GenericWrapper<Incremented>>("example.Wrapper", "example.GenericWrapper"),
  );
  ActorTestKit::with_setup("EventSourcedEventAdapterSpec", setup)
}

/// `EventSourcedEventAdapterSpec.scala:106-113`.
fn behavior(probe: ActorRef<String>, adapter: impl EventAdapter<String>) -> Behavior<String> {
  EventSourcedBehavior::new(
    PERSISTENCE_ID,
    String::new(),
    move |_, command: &String| {
      let probe = probe.clone();
      Effect::persist(command.clone()).then_run(move |state: &String| probe.tell(state.clone()))
    },
    |state: String, event: &String| state + event,
  )
  .event_adapter(adapter)
  .into_behavior()
}

/// Sends each command, and expects the state after it. Then sends `last` to a second actor, whose
/// answer shows what the replay made of the events before.
fn expect_replayed<A: EventAdapter<String>>(adapter: fn() -> A, live: &[(&str, &str)], last: &str, replayed: &str) {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  let first = kit.spawn(behavior(probe.actor_ref().clone(), adapter()));
  for (command, _) in live {
    first.tell((*command).to_owned());
  }
  for (_, state) in live {
    probe.expect_message((*state).to_owned());
  }

  let second = kit.spawn(behavior(probe.actor_ref().clone(), adapter()));
  second.tell(last.to_owned());
  probe.expect_message(replayed.to_owned());
}

/// `EventSourcedEventAdapterSpec.scala:117-131`.
#[test]
fn wrap_single_events() {
  expect_replayed(|| WrapperEventAdapter, &[("a", "a"), ("b", "ab")], "c", "<a><b>c");
}

/// `EventSourcedEventAdapterSpec.scala:133-149`.
#[test]
fn filter_unused_events() {
  expect_replayed(|| FilterEventAdapter, &[("a", "a"), ("b", "ab"), ("c", "abc")], "d", "ACd");
}

/// `EventSourcedEventAdapterSpec.scala:151-165`.
#[test]
fn split_one_event_into_several() {
  expect_replayed(|| SplitEventAdapter, &[("a", "a"), ("bc", "abc")], "d", "<A><B><C>d");
}

/// `EventSourcedEventAdapterSpec.scala:167-181`.
#[test]
fn support_manifest() {
  expect_replayed(|| EventAdapterWithManifest, &[("a", "a"), ("bcd", "abcd")], "e", "A1BCD3e");
}

#[derive(Clone)]
enum Command {
  Increment,
  IncrementWithPersistAll(usize),
  GetValue(ActorRef<State>),
}

#[derive(Clone, Debug, PartialEq)]
struct State {
  value: u64,
  history: Vec<u64>,
}

/// The part of `EventSourcedBehaviorSpec.scala:185-322` that this spec uses.
fn counter() -> Behavior<Command> {
  EventSourcedBehavior::new(
    PERSISTENCE_ID,
    State { value: 0, history: Vec::new() },
    |state: &State, command: &Command| match command {
      | Command::Increment => Effect::persist(Incremented(1)),
      | Command::IncrementWithPersistAll(count) => Effect::persist_all(vec![Incremented(1); *count]),
      | Command::GetValue(reply_to) => {
        reply_to.tell(state.clone());
        Effect::none()
      },
    },
    |mut state: State, Incremented(delta): &Incremented| {
      state.history.push(state.value);
      state.value += delta;
      state
    },
  )
  .event_adapter(GenericWrapperEventAdapter)
  .into_behavior()
}

fn expect_state(kit: &ActorTestKit, counter: &ActorRef<Command>, value: u64) {
  let replies = kit.create_test_probe();
  counter.tell(Command::GetValue(replies.actor_ref().clone()));
  replies.expect_message(State { value, history: (0..value).collect() });
}

/// The fields that decide whether two `EventEnvelope`s of the original are equal. Its offset repeats the
/// sequence number (`PersistenceTestKitReadJournal.scala:98-112`).
type Envelope = (String, u64, GenericWrapper<Incremented>);

fn envelope(sequence_nr: u64) -> Envelope {
  (PERSISTENCE_ID.to_owned(), sequence_nr, GenericWrapper(Incremented(1)))
}

/// Reads the stored events from the journal without an event adapter, as `currentEventsByPersistenceId`
/// of the read journal does.
fn current_events(kit: &ActorTestKit) -> Vec<Envelope> {
  let probe = kit.create_test_probe::<Option<Envelope>>();
  let events = probe.actor_ref().clone();
  let reader = kit.spawn(Behaviors::receive_message(move |response: ReplayResponse| {
    match response {
      | ReplayResponse::ReplayedMessage(repr) => {
        let event = stored(&repr.payload).expect("the journal form of an event");
        events.tell(Some((repr.persistence_id.to_string(), repr.sequence_nr, event)));
      },
      | ReplayResponse::RecoverySuccess { .. } => events.tell(None),
      | ReplayResponse::ReplayBatchReady { .. } => panic!("nobody asked for batches"),
      | ReplayResponse::ReplayMessagesFailure { cause } => panic!("the journal failed: {cause}"),
    }
    Behaviors::same()
  }));
  let reader = reader.to_classic().expect("a classic reference");
  let persistence = Persistence::get(&kit.system().classic().downgrade()).expect("the extension");
  let request = ReplayMessages {
    from_sequence_nr: 0,
    to_sequence_nr: u64::MAX,
    max: u64::MAX,
    persistence_id: PERSISTENCE_ID.to_owned(),
    persistent_actor: reader.clone(),
  };
  persistence.journal_for("").expect("the default journal").tell(request, reader);
  from_fn(|| probe.receive_message()).collect()
}

/// `EventSourcedEventAdapterSpec.scala:183-204`.
#[test]
fn adapt_events() {
  let kit = test_kit();
  let first = kit.spawn(counter());
  first.tell(Command::Increment);
  expect_state(&kit, &first, 1);
  assert_eq!(current_events(&kit), [envelope(1)]);

  let second = kit.spawn(counter());
  expect_state(&kit, &second, 1);
}

/// `EventSourcedEventAdapterSpec.scala:206-225`.
#[test]
fn adapter_multiple_events_with_persist_all() {
  let kit = test_kit();
  let first = kit.spawn(counter());
  first.tell(Command::IncrementWithPersistAll(2));
  expect_state(&kit, &first, 2);
  assert_eq!(current_events(&kit), [envelope(1), envelope(2)]);

  let second = kit.spawn(counter());
  expect_state(&kit, &second, 2);
}
