// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0 `DurableStateBehaviorTestKitSpec`
//! (`persistence-testkit/src/test/scala/org/apache/pekko/persistence/testkit/scaladsl/`).
//!
//! The case "detect a non-serializable state" is not ported yet: the write of the aggregate refuses
//! such a state before the test kit can name it.

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::{
  actor_ref::{ActorRef, ActorRefResolver},
  behavior::{Behavior, Behaviors},
};
use fraktor_persistence_testkit::{
  dilated,
  fault::WakeGate,
  kit::DurableStateTestKitPlugin,
  memory::InMemoryDurableStateStore,
  state_kit::{DurableStateBehaviorTestKit, SerializationSettings},
};
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::StateSourcedEffectorConfig,
  SnapshotAdapter,
};
use fraktor_testkit_typed::{
  actor_test_kit::{ActorTestKit, TestKitCommand},
  TestKitSettings,
};

/// The reply that has a serializer.
#[derive(Clone, Debug, PartialEq)]
struct Done;

/// The reply that has none.
#[derive(Clone, Debug, PartialEq)]
struct NotSerializableReply;

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Increment,
  IncrementWithConfirmation(ActorRef<Done>),
  PersistNotSerializableState,
  NotSerializable,
  ReplyNotSerializable(ActorRef<NotSerializableReply>),
}

#[derive(Clone, Debug, PartialEq)]
enum State {
  Real(i32),
  NotSerializable(i32),
}

/// The state of an aggregate that starts with none, which is `null` in the original.
type OptionalState = Option<State>;

/// Writes what the original marks with `CborSerializable`, and refuses the rest.
struct TestSerializer(Arc<ActorRefResolver>);

impl TestSerializer {
  fn text_of(&self, message: &Message) -> Option<String> {
    let resolver = &self.0;
    match (message.downcast_ref::<Command>(), message.downcast_ref::<State>()) {
      | (Some(Command::Increment), _) => Some("increment".into()),
      | (Some(Command::PersistNotSerializableState), _) => Some("persist".into()),
      | (Some(Command::IncrementWithConfirmation(to)), _) => {
        Some(format!("confirm {}", resolver.to_serialization_format(to)))
      },
      | (Some(Command::ReplyNotSerializable(to)), _) => Some(format!("reply {}", resolver.to_serialization_format(to))),
      | (_, Some(State::Real(value))) => Some(format!("real {value}")),
      | _ => match message.downcast_ref::<OptionalState>() {
        | Some(None) => Some("none".into()),
        | Some(Some(State::Real(value))) => Some(format!("some {value}")),
        | _ => message.is::<Done>().then(|| "done".into()),
      },
    }
  }

  fn read(&self, text: &str) -> Option<Message> {
    let resolver = &self.0;
    Some(match text.split_once(' ').unwrap_or((text, "")) {
      | ("increment", _) => Message::new(Command::Increment),
      | ("persist", _) => Message::new(Command::PersistNotSerializableState),
      | ("confirm", to) => Message::new(Command::IncrementWithConfirmation(resolver.resolve_actor_ref(to))),
      | ("reply", to) => Message::new(Command::ReplyNotSerializable(resolver.resolve_actor_ref(to))),
      | ("real", value) => Message::new(State::Real(value.parse().ok()?)),
      | ("none", _) => Message::new(OptionalState::None),
      | ("some", value) => Message::new(Some(State::Real(value.parse().ok()?))),
      | ("done", _) => Message::new(Done),
      | _ => return None,
    })
  }
}

fn refused(what: &str) -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, format!("no serializer for {what}"))
}

impl Serializer for TestSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9500)
  }

  fn class_name(&self) -> &str {
    "TestSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    self.text_of(message).map(String::into_bytes).ok_or_else(|| refused(message.payload_type_name()))
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let text = String::from_utf8_lossy(bytes);
    self.read(&text).ok_or_else(|| refused(&text))
  }
}

/// An actor system, and the store in which its aggregates keep their states.
fn actors() -> (ActorTestKit, Arc<InMemoryDurableStateStore>) {
  let store = Arc::new(InMemoryDurableStateStore::new());
  let serialization = SerializationSetup::new(|cx| {
    let types = cx.types();
    let bound = vec![
      types.register::<Command>("Command"),
      types.register::<State>("State"),
      types.register::<OptionalState>("OptionalState"),
      types.register::<Done>("Done"),
    ];
    let serializer = Arc::new(TestSerializer(ActorRefResolver::get(cx.system())));
    vec![SerializerDetails::new("test", serializer, bound)]
  });
  let settings = TestKitSettings::new().with_single_expect_default_timeout(dilated(Duration::from_millis(500)));
  let actors = ActorTestKit::with_setup_and_settings(
    "DurableStateBehaviorTestKitSpec",
    ActorSystemSetup::empty()
      .with_setup(serialization)
      .with_setup(DurableStateTestKitPlugin::persistence_setup(&store)),
    settings,
  );
  (actors, store)
}

type Kit<'a> = DurableStateBehaviorTestKit<'a, Command, State, TestKitCommand>;

fn on_command(state: &State, command: &Command) -> Effect<State> {
  match (state, command) {
    | (State::Real(value), Command::Increment) => Effect::persist(State::Real(value + 1)).into(),
    | (State::Real(value), Command::IncrementWithConfirmation(to)) => {
      Effect::persist(State::Real(value + 1)).then_reply(to.clone(), |_| Done).into()
    },
    | (State::Real(value), Command::PersistNotSerializableState) => {
      Effect::persist(State::NotSerializable(value + 1)).into()
    },
    | (_, Command::NotSerializable) => Effect::none().into(),
    | (_, Command::ReplyNotSerializable(to)) => Effect::reply(to.clone(), NotSerializableReply).into(),
    | (state, command) => panic!("Unexpected state [{state:?}] and command [{command:?}]"),
  }
}

/// `TestCounter` of the original.
fn counter(empty: State) -> DurableStateBehavior<Command, State> {
  DurableStateBehavior::new("durable-state-test", empty, on_command)
}

fn create_with<'a>(
  actors: &'a ActorTestKit,
  store: &Arc<InMemoryDurableStateStore>,
  empty: State,
  settings: SerializationSettings,
) -> Kit<'a> {
  Kit::with_settings(actors, store.clone(), counter(empty).into_behavior(), settings)
}

fn create<'a>(actors: &'a ActorTestKit, store: &Arc<InMemoryDurableStateStore>) -> Kit<'a> {
  create_with(actors, store, State::Real(0), SerializationSettings::ENABLED)
}

/// Stores [`State::NotSerializable`] as a number, which has a serializer.
struct AsNumber;

impl SnapshotAdapter<State> for AsNumber {
  fn adapt_to_journal(&self, state: &State) -> Message {
    let (State::Real(value) | State::NotSerializable(value)) = state;
    Message::new(State::Real(*value))
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<State, ActorError> {
    payload.downcast_ref::<State>().cloned().ok_or_else(|| ActorError::message("not a state"))
  }
}

/// The message of the panic of `body`.
fn failure<R>(body: impl FnOnce() -> R) -> String {
  let panic = catch_unwind(AssertUnwindSafe(body)).err().expect("a failed assertion");
  panic.downcast::<String>().map_or_else(|panic| (*panic.downcast::<&str>().expect("a text")).to_owned(), |text| *text)
}

fn assert_starts_with(text: &str, start: &str) {
  assert!(text.starts_with(start), "{text}");
}

#[test]
fn run_commands_and_expose_the_resulting_state() {
  let (actors, store) = actors();
  let mut kit = create(&actors, &store);
  let first = kit.run_command(Command::Increment);
  assert_eq!((first.command(), first.state()), (&Command::Increment, &State::Real(1)));
  let second = kit.run_command(Command::Increment);
  let real = |state: &State| if let State::Real(value) = state { Some(*value) } else { None };
  assert_eq!(second.state_matching(real), 2);
  let other = |state: &State| if let State::NotSerializable(value) = state { Some(*value) } else { None };
  assert_starts_with(&failure(|| second.state_matching(other)), "Expected state");
}

#[test]
fn run_commands_with_replies() {
  let (actors, store) = actors();
  let result = create(&actors, &store).run_command_with_reply(Command::IncrementWithConfirmation);
  assert_eq!(result.state(), &State::Real(1));
  assert_eq!(result.reply(), &Done);
  assert_eq!(result.reply_matching(|reply| Some(reply.clone())), Done);
  assert!(!result.has_no_reply());
}

#[test]
fn detect_a_missing_reply() {
  let (actors, store) = actors();
  let mut kit = create(&actors, &store);
  let message = failure(|| kit.run_command_with_reply(|_: ActorRef<Done>| Command::Increment));
  assert_starts_with(&message, "Missing expected reply");
}

#[test]
fn expose_the_current_state() {
  let (actors, store) = actors();
  let mut kit = create(&actors, &store);
  assert_eq!(kit.state(), State::Real(0));
  kit.run_command(Command::Increment);
  assert_eq!(kit.state(), State::Real(1));
}

#[test]
fn handle_a_null_empty_state() {
  let (actors, store) = actors();
  let start = |state: &OptionalState, command: &Command| match (state, command) {
    | (None, Command::Increment) => Effect::persist(Some(State::Real(1))),
    | (state, command) => panic!("Unexpected state [{state:?}] and command [{command:?}]"),
  };
  let behavior = DurableStateBehavior::new("durable-state-test", None, start).into_behavior();
  let mut kit = DurableStateBehaviorTestKit::<Command, OptionalState, _>::new(&actors, store, behavior);
  assert_eq!(kit.state(), None);
  assert_eq!(kit.run_command(Command::Increment).state(), &Some(State::Real(1)));
}

#[test]
fn recover_state_when_restarted() {
  let (actors, store) = actors();
  let mut kit = create(&actors, &store);
  kit.run_command(Command::Increment);
  kit.run_command(Command::Increment);
  assert_eq!(kit.restart().state(), &State::Real(2));
  assert_eq!(kit.state(), State::Real(2));
}

#[test]
fn clear_the_state_and_restart() {
  let (actors, store) = actors();
  let mut kit = create(&actors, &store);
  kit.run_command(Command::Increment);
  kit.clear();
  assert_eq!(kit.state(), State::Real(0));
}

/// Pekko's store has a write as soon as the actor has begun it, so a clear always comes after it
/// (`PersistenceTestKitDurableStateStore.scala:60-62,81-88`).
#[test]
fn clear_the_state_for_good_while_a_write_is_open() {
  let (actors, store) = actors();
  let mut kit = Kit::new(&actors, store.clone(), counter(State::Real(0)).into_behavior());
  let gate = WakeGate::new();
  store.arm_gate(gate.clone());
  assert_starts_with(
    &failure(|| kit.run_command(Command::Increment)),
    "The DurableStateBehavior did not tell its state",
  );
  assert!(gate.is_parked(), "the write is open");
  kit.clear();
  gate.release();
  // Nothing tells that a write without an effect has ended, so the store gets time to apply it.
  let probe = actors.create_test_probe::<()>();
  probe.expect_no_message_within(dilated(Duration::from_millis(100)));
  assert_eq!(store.stored_revision("durable-state-test"), 0);
  assert_eq!(kit.restart().state(), &State::Real(0));
}

#[test]
fn start_with_an_empty_durable_state_store() {
  let (actors, store) = actors();
  let start = || Kit::new(&actors, store.clone(), counter(State::Real(0)).into_behavior());
  assert_eq!(start().run_command(Command::Increment).state(), &State::Real(1));
  assert_eq!(start().state(), State::Real(0));
}

#[test]
fn detect_a_non_serializable_command() {
  let (actors, store) = actors();
  let mut kit = create(&actors, &store);
  let message = failure(|| kit.run_command(Command::NotSerializable));
  assert_starts_with(&message, "Command [NotSerializable] isn't serializable: ");
  assert!(message.contains("no serializer for"), "{message}");
}

/// Not the case "detect a non-serializable state" of the original, whose store keeps any object.
/// Here the aggregate serializes each state for its store, so a state without a serializer fails that
/// write. The test kit sees such a state only when an adapter stores it in another form.
#[test]
fn detect_a_non_serializable_state_that_an_adapter_stores() {
  let (actors, store) = actors();
  let config = StateSourcedEffectorConfig::new("adapted", || State::Real(0), AsNumber);
  let behavior = DurableStateBehavior::from_config(config, |state, command, _| on_command(state, command));
  let mut kit = Kit::new(&actors, store.clone(), behavior.into_behavior());
  let message = failure(|| kit.run_command(Command::PersistNotSerializableState));
  assert_starts_with(&message, "State [NotSerializable(1)] isn't serializable: ");
  assert_eq!(store.stored_revision("adapted"), 1, "the store has the state");
}

#[test]
fn detect_a_non_serializable_empty_state() {
  let (actors, store) = actors();
  let mut kit = create_with(&actors, &store, State::NotSerializable(0), SerializationSettings::ENABLED);
  let message = failure(|| kit.run_command(Command::Increment));
  assert_starts_with(&message, "Empty State [NotSerializable(0)] isn't serializable: ");
}

#[test]
fn detect_a_non_serializable_reply() {
  let (actors, store) = actors();
  let mut kit = create(&actors, &store);
  let message = failure(|| kit.run_command_with_reply(Command::ReplyNotSerializable));
  assert_starts_with(&message, "Reply [NotSerializableReply] isn't serializable: ");
}

#[test]
fn allow_serialization_verification_to_be_disabled() {
  let (actors, store) = actors();
  let mut kit = create_with(&actors, &store, State::Real(0), SerializationSettings::DISABLED);
  assert_eq!(kit.run_command(Command::NotSerializable).state(), &State::Real(0));
}

#[test]
fn only_allow_durable_state_behavior() {
  let (actors, store) = actors();
  let empty: Behavior<Command> = Behaviors::empty();
  let message = failure(|| Kit::new(&actors, store, empty));
  assert_starts_with(&message, "Only DurableStateBehavior, or nested DurableStateBehavior allowed.");
}

#[test]
fn support_a_catch_all_signal_handler() {
  let (actors, store) = actors();
  let behavior = counter(State::Real(0)).receive_signal(|_, _, _| Ok(true));
  let mut kit = Kit::new(&actors, store, behavior.into_behavior());
  assert_eq!(kit.run_command(Command::Increment).state(), &State::Real(1));
}
