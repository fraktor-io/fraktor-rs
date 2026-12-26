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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/MessageContainerSerializerSpec.scala`.
//!
//! Its `DaemonMsgCreate` case (lines 50-55) is in `daemon_msg_create/constructor_arguments_spec.rs`.

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_selection::{ActorSelectionMessage, SelectChildPattern, SelectionPathElement},
    Kill,
  },
  message::Message,
  serialization::SerializationErrorKind,
};
use fraktor_remote_kernel::kernel::{control::ProtoWriter, serialization::MessageContainerSerializer};

use crate::Fixture;

fn selection(message: Message, wildcard_fan_out: bool) -> ActorSelectionMessage {
  let name = |name: &str| SelectionPathElement::ChildName(name.to_owned());
  let elements = vec![
    name("user"),
    name("a"),
    name("b"),
    SelectionPathElement::Parent,
    SelectionPathElement::ChildPattern(SelectChildPattern::new("*")),
    name("c"),
  ];
  ActorSelectionMessage::new(message, elements, wildcard_fan_out)
}

/// Lines 32-34.
#[test]
fn resolve_serializer_for_actor_selection_message() {
  let fixture = Fixture::new();
  let message = Message::new(selection(Message::new(Kill), true));
  let bound = fixture.serialization.find_serializer_for(&message).expect("a bound serializer");
  assert_eq!(bound.class_name(), MessageContainerSerializer::NAME);
}

/// Lines 36-48.
#[test]
fn serialize_and_deserialize_actor_selection_message() {
  let fixture = Fixture::new();
  for wildcard_fan_out in [true, false] {
    let sent = selection(Message::new(String::from("hello")), wildcard_fan_out);
    let read = fixture.round_trip(MessageContainerSerializer::NAME, &Message::new(sent.clone()));
    let read = read.downcast_ref::<ActorSelectionMessage>().expect("a selection");
    assert_eq!(read.message().downcast_ref::<String>().map(String::as_str), Some("hello"));
    assert_eq!((read.elements(), read.wildcard_fan_out()), (sent.elements(), wildcard_fan_out));
  }
}

/// `wildcardFanOut` is optional on the wire (`MessageContainerSerializer.scala:93`).
#[test]
fn a_selection_without_a_fan_out_flag_has_none() {
  let fixture = Fixture::new();
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(b"hello");
  writer.varint::<2>(20);
  let read = |bytes: &[u8]| fixture.serialization.deserialize(bytes, MessageContainerSerializer::DEFAULT_ID, "");
  let message = read(&writer.finish()).expect("a selection");
  let selection = message.downcast_ref::<ActorSelectionMessage>().expect("a selection");
  assert_eq!((selection.wildcard_fan_out(), selection.elements()), (false, [].as_slice()));

  let error = read(b"").expect_err("the enclosed message is required");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

#[test]
fn other_messages_are_refused() {
  let fixture = Fixture::new();
  let serializer = fixture.serialization.serializer_by_identity(MessageContainerSerializer::DEFAULT_ID);
  let error = serializer.expect("the serializer").to_binary(&Message::new(1_i32)).expect_err("not a selection");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
}
