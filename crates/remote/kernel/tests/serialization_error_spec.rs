// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/SerializationErrorSpec.scala`
//! (Pekko v2.0.0, 2 cases, #446).

extern crate fraktor_remote_testkit;

mod support {
  mod artery_nodes;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod stage_pipe;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_host;

  pub(super) use artery_nodes::{ArteryNode, ArteryNodes, LoggedError};
}

use std::{
  any::type_name,
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_selection::ActorSelection, setup::ActorSystemSetup, ActorIdentity, Identify},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, SerializationSettings,
    Serializer, SerializerId,
  },
};
use fraktor_remote_kernel::kernel::instrument::RemoteInstruments;
use fraktor_remote_testkit::FakeClock;
use support::{ArteryNode, ArteryNodes, LoggedError};

/// `SerializationErrorSpec.scala:26`. No serializer is bound to it.
struct NotSerializableMsg;

/// A message whose serializer throws an `IllegalArgumentException` with the text of a `NotSerializableException`.
struct LookalikeMsg;

struct LookalikeSerializer;

impl LookalikeSerializer {
  const TEXT: &str = "SerializationError { kind: NotSerializable, message: \"No configured serialization-bindings\" }";
}

impl Serializer for LookalikeSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(89)
  }
  fn class_name(&self) -> &str {
    "LookalikeSerializer"
  }
  fn include_manifest(&self) -> bool {
    false
  }
  fn to_binary(&self, _: &Message) -> Result<Vec<u8>, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::IllegalArgument, Self::TEXT))
  }
  fn deserialize_binary(
    &self,
    _: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(LookalikeMsg))
  }
}

fn no_instruments() -> RemoteInstruments<Message> {
  RemoteInstruments::new(Vec::new(), FakeClock::default(), |_| {})
}

/// The two systems, and the actor of the first one that gets the answers.
struct Fixture {
  nodes: ArteryNodes,
  test_actor: ActorRef,
  got: Arc<Mutex<Vec<Message>>>,
  echo: ActorSelection,
}

impl Fixture {
  fn new() -> Self {
    let lookalike = SerializationSetup::new(|cx| {
      let types = vec![cx.types().register::<LookalikeMsg>("LookalikeMsg")];
      vec![SerializerDetails::new("lookalike", Arc::new(LookalikeSerializer), types)]
    });
    let mut system = ArteryNode::start("local", 25520, ActorSystemSetup::empty().with_setup(lookalike), no_instruments);
    // This will cause a deserialization error (`SerializationErrorSpec.scala:33-40`).
    let identifiers = SerializationSettings::default()
      .with_identifier("org.apache.pekko.serialization.ByteArraySerializer", SerializerId::new(-4));
    let mut system_b =
      ArteryNode::start("systemB", 25521, ActorSystemSetup::empty().with_setup(identifiers), no_instruments);
    system_b.start_echo("echo");
    let echo = system.system.actor_selection_from_string(&system_b.user_path("echo"));
    let (test_actor, got) = system.test_actor();
    Self { nodes: ArteryNodes::connect(system, system_b), test_actor, got, echo }
  }

  /// Takes the one message that the test actor has got (`expectMsg`).
  fn expect_message(&mut self) -> Message {
    self.nodes.settle();
    let mut got = mem::take(&mut *self.got.lock().expect("messages"));
    assert_eq!(got.len(), 1, "messages: {got:?}");
    got.remove(0)
  }

  /// Asks the remote actor for its reference (`SerializationErrorSpec.scala:48-51`, `65-68`).
  fn identify(&mut self) -> ActorRef {
    self.echo.tell(Identify::new(None::<Message>), self.test_actor.clone());
    let answer = self.expect_message();
    let identity = answer.downcast_ref::<ActorIdentity>().expect("an identity");
    let remote = identity.actor_ref().expect("the remote actor").clone();
    assert!(!remote.is_local(), "{remote} is no remote reference");
    remote
  }

  fn expect_echo(&mut self, remote: &ActorRef, text: &str) {
    remote.tell(text.to_owned(), self.test_actor.clone());
    let answer = self.expect_message();
    assert_eq!(answer.downcast_ref::<String>().map(String::as_str), Some(text));
    assert_eq!(self.nodes.take_errors(), [vec![], vec![]], "{text} leads to an error");
  }

  /// Sends `message`, which nobody gets, and returns what each system logs of it (`EventFilter.intercept`).
  fn expect_failure<M: Send + Sync + 'static>(&mut self, remote: &ActorRef, message: M) -> [Vec<LoggedError>; 2] {
    remote.tell(message, self.test_actor.clone());
    self.nodes.settle();
    assert!(self.got.lock().expect("messages").is_empty(), "the message comes back");
    self.nodes.take_errors()
  }
}

/// `SerializationErrorSpec.scala:47-62`.
#[test]
fn be_logged_when_serialize_fails() {
  let mut fixture = Fixture::new();
  let remote = fixture.identify();
  fixture.expect_echo(&remote, "ping");

  let [here, there] = fixture.expect_failure(&remote, NotSerializableMsg);
  let [(text, kind, _)] = &here[..] else { panic!("one error: {here:?}") };
  assert_eq!(*text, format!("Failed to serialize message [{}].", type_name::<NotSerializableMsg>()));
  // Pekko filters on the class of the cause, `java.io.NotSerializableException`.
  assert_eq!(*kind, Some(SerializationErrorKind::NotSerializable), "{here:?}");
  assert_eq!(there, [], "the message reaches the other system");

  fixture.expect_echo(&remote, "ping2");
}

/// `SerializationErrorSpec.scala:64-81`.
#[test]
fn be_logged_when_deserialize_fails() {
  let mut fixture = Fixture::new();
  let remote = fixture.identify();
  fixture.expect_echo(&remote, "ping");

  let [here, there] = fixture.expect_failure(&remote, b"boom".to_vec());
  assert_eq!(here, [], "the message does not leave its system");
  let [(text, kind, _)] = &there[..] else { panic!("one error: {there:?}") };
  assert_eq!(
    text,
    "Failed to deserialize message from [fraktor://local@localhost:25520] with serializer id [4] and manifest []."
  );
  // `Codecs.scala:700-705` logs what the serializer threw.
  assert_eq!(*kind, Some(SerializationErrorKind::NotSerializable), "{there:?}");

  fixture.expect_echo(&remote, "ping2");
}

/// Negative control of the two cases above: a cause of another class fails them, though its text is that of a
/// `NotSerializableException`.
#[test]
fn a_cause_of_another_class_with_the_same_text_is_rejected() {
  let mut fixture = Fixture::new();
  let remote = fixture.identify();

  let [here, there] = fixture.expect_failure(&remote, LookalikeMsg);
  let [(text, kind, cause)] = &here[..] else { panic!("one error: {here:?}") };
  assert_eq!(*text, format!("Failed to serialize message [{}].", type_name::<LookalikeMsg>()));
  assert!(cause.contains("NotSerializable,"), "a check of the text would take this cause: {cause}");
  assert_eq!(*kind, Some(SerializationErrorKind::IllegalArgument), "{here:?}");
  assert_eq!(there, [], "the message reaches the other system");

  fixture.expect_echo(&remote, "ping");
}
