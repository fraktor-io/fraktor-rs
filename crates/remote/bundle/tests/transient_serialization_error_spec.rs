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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/TransientSerializationErrorSpec.scala` and of
//! `remote/src/test/scala/org/apache/pekko/remote/artery/TransientSerializationErrorSpec.scala` (Pekko v2.0.0, #446).
//!
//! Both run the one case of `AbstractTransientSerializationErrorSpec`, the first over classic remoting and the second
//! over Artery. fraktor has no classic remoting, so the case runs over Artery. An exception of a serializer is an error
//! here, because a serializer returns what Pekko's throws.

use std::{borrow::Cow, sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
    SerializerWithStringManifest,
  },
  timing::timeout::Timeout,
};

mod artery_system {
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod system;
  mod wire;

  pub(super) use system::{dilated, ArterySystem, Probe};
}

use artery_system::{dilated, ArterySystem, Probe};

struct ManifestNotSerializable;
struct ManifestIllegal;
struct ToBinaryNotSerializable;
struct ToBinaryIllegal;
struct NotDeserializable;
struct IllegalOnDeserialize;
struct RuntimeOnDeserialize;

struct TestSerializer;

impl TestSerializer {
  /// Binds the seven messages to this serializer (`serialization-bindings`, `:76-84`).
  fn setup() -> ActorSystemSetup {
    ActorSystemSetup::empty().with_setup(SerializationSetup::new(|context| {
      let types = context.types();
      let bound = vec![
        types.register::<ManifestNotSerializable>("ManifestNotSerializable"),
        types.register::<ManifestIllegal>("ManifestIllegal"),
        types.register::<ToBinaryNotSerializable>("ToBinaryNotSerializable"),
        types.register::<ToBinaryIllegal>("ToBinaryIllegal"),
        types.register::<NotDeserializable>("NotDeserializable"),
        types.register::<IllegalOnDeserialize>("IllegalOnDeserialize"),
        types.register::<RuntimeOnDeserialize>("RuntimeOnDeserialize"),
      ];
      vec![SerializerDetails::new("test", Arc::new(Self), bound)]
    }))
  }

  fn not_serializable(text: &str) -> SerializationError {
    SerializationError::new(SerializationErrorKind::NotSerializable, text)
  }

  fn illegal(text: &str) -> SerializationError {
    SerializationError::new(SerializationErrorKind::IllegalArgument, text)
  }
}

impl Serializer for TestSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(666)
  }

  fn class_name(&self) -> &str {
    "TestSerializer"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    if message.is::<ToBinaryNotSerializable>() {
      Err(Self::not_serializable("no bytes"))
    } else if message.is::<ToBinaryIllegal>() {
      Err(Self::illegal("illegal bytes"))
    } else {
      Ok(Vec::new())
    }
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    context: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.deserialize_binary_with_manifest(bytes, "", context)
  }
}

impl SerializerWithStringManifest for TestSerializer {
  fn manifest(&self, message: &Message) -> Cow<'static, str> {
    self.try_manifest(message).expect("the callers ask for the error")
  }

  fn try_manifest(&self, message: &Message) -> Result<Cow<'static, str>, SerializationError> {
    Ok(Cow::Borrowed(if message.is::<ManifestNotSerializable>() {
      return Err(Self::not_serializable("no manifest"));
    } else if message.is::<ManifestIllegal>() {
      return Err(Self::illegal("illegal manifest"));
    } else if message.is::<ToBinaryNotSerializable>() {
      "TBNS"
    } else if message.is::<ToBinaryIllegal>() {
      "TI"
    } else if message.is::<NotDeserializable>() {
      "ND"
    } else if message.is::<IllegalOnDeserialize>() {
      "IOD"
    } else if message.is::<RuntimeOnDeserialize>() {
      "ROD"
    } else {
      return Err(Self::not_serializable("another message"));
    }))
  }

  fn deserialize_binary_with_manifest(
    &self,
    _: &[u8],
    manifest: &str,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(match manifest {
      | "IOD" => Self::illegal("illegal message"),
      | "ROD" => SerializationError::new(SerializationErrorKind::Other, "simulated deserialization failure"),
      | _ => Self::not_serializable("no message"),
    })
  }
}

/// `system` and `system2`, which have the same name, and `/user/echo` in the second one.
struct Pair {
  system: ArterySystem,
  system2: ArterySystem,
  test_actor: ActorRef,
  received: Probe<Message>,
}

impl Pair {
  fn start() -> Self {
    let start = || ArterySystem::start("TransientSerializationErrorSpec", TestSerializer::setup());
    let (mut system, mut system2) = (start(), start());
    system2.answering("echo", |message| message);
    let (test_actor, received) = system.probe("testActor");
    Self { system, system2, test_actor, received }
  }

  /// Sends the seven messages between two pings with `tell`, and checks what each of them has led to.
  ///
  /// A message that reaches the other system has the serializer `identifier` in its header, and `manifests` are the
  /// ones of the last three.
  fn stays_alive(&mut self, tell: impl Fn(Message, ActorRef), identifier: u32, manifests: [&str; 3]) {
    let (sent, received) = (self.system.errors(), self.system2.errors());
    let ping = || {
      tell(Message::new("ping".to_owned()), self.test_actor.clone());
      let answer = self.received.next("no answer");
      assert_eq!(answer.downcast_ref::<String>().map(String::as_str), Some("ping"));
    };

    ping();

    // None of these may tear down the connection.
    for message in [
      Message::new(ManifestIllegal),
      Message::new(ManifestNotSerializable),
      Message::new(ToBinaryIllegal),
      Message::new(ToBinaryNotSerializable),
      Message::new(NotDeserializable),
      Message::new(IllegalOnDeserialize),
      Message::new(RuntimeOnDeserialize),
    ] {
      tell(message, self.test_actor.clone());
    }

    // The connection is still there.
    ping();

    for cause in ["illegal manifest", "no manifest", "illegal bytes", "no bytes"] {
      let error = sent.next(cause);
      assert!(error.starts_with("Failed to serialize message [") && error.contains(cause), "{cause}: {error}");
    }
    for manifest in manifests {
      let error = received.next(manifest);
      let expected = format!("with serializer id [{identifier}] and manifest [{manifest}].");
      assert!(error.starts_with("Failed to deserialize message from ["), "{error}");
      assert!(error.contains(&expected), "{expected}: {error}");
    }
    sent.stays_silent(Duration::ZERO);
    received.stays_silent(Duration::ZERO);
    assert_eq!((self.system.troubles(), self.system2.troubles()), (vec![], vec![]), "a connection is lost");
  }
}

/// "stay alive after a transient exception from the serializer" (`:102-124`).
#[test]
fn stay_alive_after_a_transient_exception_from_the_serializer() {
  let mut pair = Pair::start();
  let selection = pair.system.system.actor_selection_from_string(&pair.system2.path_of("echo"));
  // The serializer of the selection calls the one of its message.
  pair.stays_alive(|message, sender| selection.tell(message, sender), 6, [""; 3]);
}

/// Not in Pekko: without a selection around them, the messages have the failing serializer themselves.
#[test]
fn stay_alive_after_a_transient_error_of_a_message_to_a_reference() {
  let mut pair = Pair::start();
  let limit = dilated(Duration::from_secs(10));
  let selection = pair.system.system.actor_selection_from_string(&pair.system2.path_of("echo"));
  let echo = selection.resolve_one(Timeout::new(limit)).try_await_result(limit).expect("the remote actor");
  pair.stays_alive(|message, sender| echo.tell(message, sender), 666, ["ND", "IOD", "ROD"]);
}
