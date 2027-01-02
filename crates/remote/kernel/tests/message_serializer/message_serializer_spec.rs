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

//! `MessageSerializer` has no spec of its own in Pekko. These cases follow `MessageSerializer.scala:27-114`;
//! the replay of `remote_message_serializer_contract.qnt` covers what a connection does with it.

use std::{borrow::Cow, sync::Arc};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, Kill},
  message::Message,
  routing::router_config::{PoolKind, RouterConfig},
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_remote_kernel::kernel::serialization::{MessageSerializer, SerializedMessage};
use fraktor_remote_port::RemoteSerializerPort;

use crate::{start_system_with, Fixture};

const MAXIMUM_PAYLOAD: usize = 64;

struct Unbound;

/// A message whose serializer panics.
struct Panicking;

struct PanickingSerializer;

impl Serializer for PanickingSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(89)
  }

  fn class_name(&self) -> &str {
    "PanickingSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _: &Message) -> Result<Vec<u8>, SerializationError> {
    panic!("the serializer panics")
  }

  fn deserialize_binary(
    &self,
    _: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(Panicking))
  }
}

fn serializer(fixture: &Fixture) -> MessageSerializer {
  MessageSerializer::new(fixture.system.downgrade(), MAXIMUM_PAYLOAD)
}

fn write(serializer: &MessageSerializer, message: &Message) -> Result<Vec<u8>, SerializationErrorKind> {
  let mut bytes = Vec::new();
  RemoteSerializerPort::serialize(serializer, message, &mut |part| bytes.extend_from_slice(part))
    .map(|()| bytes)
    .map_err(|error| error.kind())
}

/// Lines 40-79.
#[test]
fn a_message_becomes_a_serialized_message_and_back() {
  let fixture = Fixture::new();
  let serializer = serializer(&fixture);
  let text = serializer.serialize(&Message::new(String::from("hi"))).expect("a string is bound");
  assert_eq!((text.message(), text.serializer_id().value(), text.manifest()), (b"hi".as_slice(), 20, ""));
  let read = serializer.deserialize(&text).expect("a string");
  assert_eq!(read.downcast_ref::<String>().map(String::as_str), Some("hi"));

  let kill = serializer.serialize(&Message::new(Kill)).expect("Kill is bound");
  assert_eq!((kill.serializer_id().value(), kill.manifest()), (16, "K"));
  assert!(serializer.deserialize(&kill).expect("a Kill").is::<Kill>());
}

/// Lines 57-78: a missing binding is reported as it is, and a failing serializer with its name.
#[test]
fn failures_to_serialize_name_the_message_and_the_serializer() {
  let fixture = Fixture::new();
  let serializer = serializer(&fixture);
  let unbound = serializer.serialize(&Message::new(Unbound)).expect_err("no binding");
  assert_eq!(unbound.kind(), SerializationErrorKind::NotSerializable);

  let local = Address::new("pekko", "local");
  let failed = serializer.serialize(&Message::new(local)).expect_err("no host");
  let text = failed.message();
  assert!(text.starts_with("Failed to serialize remote message ["), "{text}");
  assert!(text.contains("using serializer [org.apache.pekko.remote.serialization.MiscMessageSerializer]"), "{text}");
  assert!(text.contains("host or port missing"), "{text}");

  let unknown = SerializedMessage::new(Vec::new(), SerializerId::new(4711), String::new());
  let error = serializer.deserialize(&unknown).expect_err("no such serializer");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

/// Lines 72-77 wrap whatever the serializer throws.
#[test]
fn a_panic_of_the_serializer_is_a_failure_to_serialize() {
  let setup = SerializationSetup::new(|cx| {
    let types = vec![cx.types().register::<Panicking>("Panicking")];
    vec![SerializerDetails::new("panicking", Arc::new(PanickingSerializer), types)]
  });
  let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(setup)));
  let failed = serializer(&fixture).serialize(&Message::new(Panicking)).expect_err("the serializer panics");
  let text = failed.message();
  assert!(text.starts_with("Failed to serialize remote message ["), "{text}");
  assert!(text.ends_with("using serializer [PanickingSerializer]. the serializer panics"), "{text}");
}

/// Lines 81-103. A buffer serves message after message and keeps nothing of the last one.
#[test]
fn a_connection_gets_the_identifier_the_manifest_and_the_bytes() {
  let fixture = Fixture::new();
  let serializer = serializer(&fixture);
  let text = |length: usize| Message::new("x".repeat(length));
  assert_eq!(serializer.identifier(&text(1)).expect("bound"), 20);
  assert_eq!(serializer.manifest(&text(1)).expect("bound"), "");
  for length in [MAXIMUM_PAYLOAD, 1, 0] {
    assert_eq!(write(&serializer, &text(length)).expect("it fits"), "x".repeat(length).as_bytes());
  }
  assert!(write(&serializer, &text(MAXIMUM_PAYLOAD + 1)).is_err());
  assert_eq!(write(&serializer, &Message::new(0x0102_0304_i32)), Ok(vec![4, 3, 2, 1]));

  let pool = Message::new(RouterConfig::new(PoolKind::SmallestMailbox, 2));
  assert_eq!(serializer.identifier(&pool).expect("pools are bound"), 16);
  let error = serializer.manifest(&pool).expect_err("no manifest");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert!(serializer.identifier(&Message::new(Unbound)).is_err());
}

/// Lines 105-113. The largest frame bounds what is written, not what is read.
#[test]
fn received_bytes_are_read_by_the_serializer_of_the_identifier() {
  let fixture = Fixture::new();
  let serializer = serializer(&fixture);
  let read =
    |id: u32, manifest: &str, bytes: &[u8]| RemoteSerializerPort::deserialize(&serializer, id, manifest, bytes);
  let number = read(19, "", &[4, 3, 2, 1]).expect("an int");
  assert_eq!(number.downcast_ref::<i32>(), Some(&0x0102_0304));
  let long = "y".repeat(MAXIMUM_PAYLOAD * 2);
  for text in [long.as_str(), "z"] {
    let message = read(20, "", text.as_bytes()).expect("a string");
    assert_eq!(message.downcast_ref::<String>().map(String::as_str), Some(text));
  }
  for (id, manifest, bytes) in [(4711, "", [].as_slice()), (16, "ZZ", &[]), (16, "A", &[0xff]), (19, "", &[1])] {
    assert!(read(id, manifest, bytes).is_err(), "{id} {manifest}");
  }
}

#[test]
fn borrows_static_manifests() {
  let fixture = Fixture::new();
  let serializer = serializer(&fixture);
  assert!(matches!(serializer.manifest(&Message::new(Kill)), Ok(Cow::Borrowed("K"))));
  assert!(matches!(serializer.manifest(&Message::new(String::new())), Ok(Cow::Borrowed(""))));
}
