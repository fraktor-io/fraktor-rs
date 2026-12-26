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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala`.
//!
//! A Rust type has no parser that returns another type (lines 180-195): `ProtobufTypeRegistry` shows
//! that such a registration does not compile. It has no class initializer that can fail either (lines
//! 211-218).

use core::{
  convert::Infallible,
  str::{from_utf8, Utf8Error},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    logging::{LogEvent, Warning},
    setup::ActorSystemSetup,
  },
  event::EventClass,
  message::Message,
  serialization::{
    setup::SerializationSetup, SerializationError, SerializationErrorKind, SerializationSettings, SerializerId,
  },
};
use fraktor_remote_kernel::kernel::{
  control::{ControlPayload, ProtoWriter},
  serialization::{
    protobuf::{ProtobufSerializer, ProtobufTypeRegistry},
    SerializedMessage,
  },
};
use std::sync::mpsc::channel;

use crate::{start_system_with, Fixture};

const SERIALIZED_MESSAGE: &str = "org.apache.pekko.remote.WireFormats$SerializedMessage";
const MY_MESSAGE_V3: &str = "org.apache.pekko.remote.protobuf.v3.ProtobufProtocolV3$MyMessageV3";
const ANOTHER_INTERFACE: &str = "ProtobufSerializerSpec$AnotherInterface";
const ANOTHER_BASE: &str = "ProtobufSerializerSpec$AnotherBase";
const RUNNABLE: &str = "java.lang.Runnable";

/// `ProtobufProtocolV3.proto:22-26`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MyMessageV3 {
  query: String,
  page_number: i32,
  result_per_page: i32,
}

impl MyMessageV3 {
  fn write(&self) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(self.query.as_bytes());
    writer.varint::<2>(i64::from(self.page_number) as u64);
    writer.varint::<3>(i64::from(self.result_per_page) as u64);
    writer.finish()
  }

  fn parse(bytes: &[u8]) -> Result<Self, Utf8Error> {
    let query = from_utf8(bytes_of(bytes, 1))?.to_owned();
    Ok(Self { query, page_number: int_of(bytes, 2), result_per_page: int_of(bytes, 3) })
  }
}

fn bytes_of(message: &[u8], number: u32) -> &[u8] {
  ControlPayload::Message(message).bytes(number).expect("a well-formed message").unwrap_or_default()
}

fn int_of(message: &[u8], number: u32) -> i32 {
  ControlPayload::Message(message).varint(number).expect("a well-formed message").unwrap_or_default() as i32
}

/// `WireFormats.proto:57-61`.
fn write_serialized_message(message: &SerializedMessage) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(message.message());
  writer.varint::<2>(i64::from(message.serializer_id().value()) as u64);
  if !message.manifest().is_empty() {
    writer.bytes::<3>(message.manifest().as_bytes());
  }
  writer.finish()
}

fn parse_serialized_message(bytes: &[u8]) -> Result<SerializedMessage, Utf8Error> {
  let manifest = from_utf8(bytes_of(bytes, 3))?.to_owned();
  Ok(SerializedMessage::new(bytes_of(bytes, 1).to_vec(), SerializerId::new(int_of(bytes, 2)), manifest))
}

struct MaliciousMessage;
struct AnotherMessage;
struct AnotherMessage2;
struct AnotherMessage3;
struct Throwing;
struct Unregistered;

/// A writer that cannot fail.
fn total<T>(write: fn(&T) -> Vec<u8>) -> impl Fn(&T) -> Result<Vec<u8>, Infallible> {
  move |message| Ok(write(message))
}

/// The writer of a message without fields.
fn empty<T>() -> impl Fn(&T) -> Result<Vec<u8>, Infallible> {
  total(|_| Vec::new())
}

fn registry() -> ProtobufTypeRegistry {
  let defaults = ProtobufTypeRegistry::DEFAULT_ALLOWED_CLASSES;
  ProtobufTypeRegistry::default()
    .with_type(
      SERIALIZED_MESSAGE,
      &[ProtobufTypeRegistry::GENERATED_MESSAGE],
      total(write_serialized_message),
      parse_serialized_message,
    )
    .with_type(MY_MESSAGE_V3, &[ProtobufTypeRegistry::GENERATED_MESSAGE], total(MyMessageV3::write), MyMessageV3::parse)
    .with_type("MaliciousMessage", &[], empty(), |_| Ok::<_, Infallible>(MaliciousMessage))
    .with_type("AnotherMessage", &[], empty(), |_| Ok::<_, Infallible>(AnotherMessage))
    .with_type("AnotherMessage2", &[ANOTHER_INTERFACE], empty(), |_| Ok::<_, Infallible>(AnotherMessage2))
    .with_type("AnotherMessage3", &[ANOTHER_BASE], empty(), |_| Ok::<_, Infallible>(AnotherMessage3))
    .with_type(
      "ThrowingParseMessage",
      &[],
      |_: &Throwing| Err::<Vec<u8>, _>("serialize-user-bug"),
      |_| Err::<Throwing, _>("parse-user-bug"),
    )
    .with_allowed_classes(defaults.into_iter().chain([
      "AnotherMessage",
      "ThrowingParseMessage",
      ANOTHER_INTERFACE,
      ANOTHER_BASE,
    ]))
}

fn fixture() -> Fixture {
  let interfaces = SerializationSetup::new(|cx| {
    cx.types().register_abstract(RUNNABLE);
    Vec::new()
  });
  let setup = ActorSystemSetup::empty().with_setup(registry()).with_setup(interfaces);
  Fixture::of(start_system_with(setup))
}

impl Fixture {
  /// Reads an empty message, as the spec does, with the serializer of the Protobuf messages.
  fn read_empty(&self, manifest: &str) -> Result<Message, SerializationError> {
    self.serialization.deserialize(&[], ProtobufSerializer::DEFAULT_ID, manifest)
  }

  fn refusal(&self, manifest: &str) -> SerializationError {
    self.read_empty(manifest).expect_err("the manifest is refused")
  }
}

fn my_message() -> MyMessageV3 {
  MyMessageV3 { query: "query1".to_owned(), page_number: 1, result_per_page: 2 }
}

/// Lines 100-104.
#[test]
fn resolve_protobuf_serializer() {
  let fixture = fixture();
  let text = SerializedMessage::new(b"hello".to_vec(), SerializerId::PRIMITIVE_STRING, String::new());
  for message in [Message::new(text), Message::new(my_message())] {
    let bound = fixture.serialization.find_serializer_for(&message).expect("a bound serializer");
    assert_eq!((bound.class_name(), bound.identifier().value()), (ProtobufSerializer::NAME, 2));
    assert!(bound.include_manifest());
  }
}

/// Lines 106-116.
#[test]
fn work_for_serialized_message() {
  let fixture = fixture();
  let hello = Message::new("hello".to_owned());
  let enclosed = fixture.serialize("org.apache.pekko.serialization.StringSerializer", &hello);
  let wire = fixture.serialize(ProtobufSerializer::NAME, &Message::new(enclosed.clone()));
  assert_eq!(wire.manifest(), SERIALIZED_MESSAGE);
  // field 1 = "hello", field 2 = 20, as `protoc` writes them.
  assert_eq!(wire.message(), b"\x0a\x05hello\x10\x14");
  let read = fixture.deserialize(&wire);
  assert_eq!(read.downcast_ref::<SerializedMessage>(), Some(&enclosed));
}

/// Lines 118-128.
#[test]
fn work_for_a_serialized_protobuf_v3_message_and_reuse_cached_handles() {
  let fixture = fixture();
  let message = Message::new(my_message());
  let first = fixture.serialize(ProtobufSerializer::NAME, &message);
  assert_eq!(first.manifest(), MY_MESSAGE_V3);
  assert_eq!(first.message(), b"\x0a\x06query1\x10\x01\x18\x02");
  assert_eq!(fixture.deserialize(&first).downcast_ref::<MyMessageV3>(), Some(&my_message()));
  let second = fixture.serialize(ProtobufSerializer::NAME, &message);
  assert_eq!(second, first);
  assert_eq!(fixture.deserialize(&second).downcast_ref::<MyMessageV3>(), Some(&my_message()));
}

/// Lines 130-136.
#[test]
fn disallow_deserialization_of_classes_that_are_neither_bound_nor_allowed() {
  let mut fixture = fixture();
  let (sender, warnings) = channel();
  let subscriber = fixture.system.function_ref("warnings", move |_, message: Message| {
    let warning = message.downcast_ref::<Warning>().expect("a warning");
    sender
      .send((warning.marker().map(|marker| marker.name().to_owned()), warning.message().map(str::to_owned)))
      .expect("a test");
  });
  fixture.system.event_stream().subscribe(Some(subscriber), EventClass::of::<Warning>());
  fixture.system.run_until_idle();
  // A refused class is checked again, and reported again.
  for _ in 0..2 {
    let error = fixture.refusal("MaliciousMessage");
    assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
    assert!(error.message().starts_with("Can't deserialize object of type [MaliciousMessage]"), "{error}");
    assert!(error.message().contains("allow list"), "{error}");
    fixture.system.run_until_idle();
    let (marker, warning) = warnings.try_recv().expect("a security warning");
    assert_eq!(marker.as_deref(), Some("SECURITY"));
    assert_eq!(warning.as_deref(), Some(error.message()));
  }
}

/// Lines 138-154. A class that no one registered is not found at all (`Serialization.scala:232-235`).
#[test]
fn reject_an_interface_and_an_unknown_class_as_a_manifest() {
  let fixture = fixture();
  let interface = fixture.refusal(RUNNABLE);
  assert_eq!(interface.kind(), SerializationErrorKind::IllegalArgument);
  assert!(interface.message().contains("allow list"), "{interface}");
  let unknown = fixture.refusal("java.lang.Object");
  assert_eq!(unknown.kind(), SerializationErrorKind::NotSerializable);
  assert_eq!(unknown.message(), "Cannot find manifest class [java.lang.Object] for serializer with id [2].");
}

/// Lines 156-178: a class is allowed by its own name, by an interface and by its superclass.
#[test]
fn allow_deserialization_of_configured_classes() {
  let fixture = fixture();
  let read = |manifest| fixture.read_empty(manifest).expect("an allowed class");
  assert!(read("AnotherMessage").is::<AnotherMessage>());
  assert!(read("AnotherMessage2").is::<AnotherMessage2>());
  assert!(read("AnotherMessage3").is::<AnotherMessage3>());
}

/// Lines 197-209. The failure of the target reaches the caller with its text.
#[test]
fn report_the_failure_of_a_parser_and_of_a_writer() {
  let fixture = fixture();
  let error = fixture.refusal("ThrowingParseMessage");
  assert_eq!(error.kind(), SerializationErrorKind::Other);
  assert_eq!(error.message(), "The protobuf parser of [ThrowingParseMessage] failed: parse-user-bug");
  let serializer = fixture.serialization.serializer_by_identity(ProtobufSerializer::DEFAULT_ID).expect("id 2");
  let error = serializer.to_binary(&Message::new(Throwing)).expect_err("the writer fails");
  assert_eq!(error.kind(), SerializationErrorKind::Other);
  assert_eq!(error.message(), "The protobuf writer of [ThrowingParseMessage] failed: serialize-user-bug");
}

/// `ProtobufSerializer.scala:148-149`, and an allowed class without `parseFrom` (`:41-47`).
#[test]
fn reject_a_message_without_a_parser() {
  let fixture = fixture();
  let error = fixture.refusal("");
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert!(error.message().starts_with("Need a protobuf message class"), "{error}");
  let error = fixture.refusal(ANOTHER_INTERFACE);
  assert_eq!(error.message(), format!("No protobuf parser is registered for class [{ANOTHER_INTERFACE}]"));
}

/// `ProtobufSerializer.scala:153-166`: the allow list does not concern a message that is written.
#[test]
fn write_every_registered_type_and_no_other() {
  let fixture = fixture();
  let serializer = fixture.serialization.serializer_by_identity(ProtobufSerializer::DEFAULT_ID).expect("id 2");
  assert_eq!(serializer.to_binary(&Message::new(MaliciousMessage)), Ok(Vec::new()));
  let unregistered = Message::new(Unregistered);
  let manifests = serializer.as_string_manifest().expect("a serializer with a manifest");
  for error in [
    serializer.to_binary(&unregistered).expect_err("no writer"),
    manifests.try_manifest(&unregistered).expect_err("no manifest"),
  ] {
    assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
    assert!(error.message().starts_with("No protobuf writer is registered for class ["), "{error}");
  }
}

/// A binding allows a class that is not on the list (`ProtobufSerializer.scala:179-208`).
#[test]
fn allow_deserialization_of_classes_that_are_bound_to_the_serializer() {
  let settings = SerializationSettings::default().with_binding("MaliciousMessage", "proto");
  let setup = ActorSystemSetup::empty().with_setup(registry()).with_setup(settings);
  let fixture = Fixture::of(start_system_with(setup));
  assert!(fixture.read_empty("MaliciousMessage").expect("a bound class").is::<MaliciousMessage>());
}

/// A system whose settings bind the parent of `MyMessageV3` to `alias`, with `allowed` as the allow list.
fn rebound(alias: &str, allowed: &[&str]) -> Fixture {
  let settings = SerializationSettings::default().with_binding(ProtobufTypeRegistry::GENERATED_MESSAGE, alias);
  let registry = registry().with_allowed_classes(allowed.iter().copied());
  Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(registry).with_setup(settings)))
}

/// The setting `none` removes a binding of `reference.conf` (`Serialization.scala:462-466`), so only the
/// allow list still admits the class (`ProtobufSerializer.scala:179-208`).
#[test]
fn the_setting_none_removes_the_default_binding() {
  let fixture = rebound("none", &[]);
  let message = Message::new(my_message());
  let error = fixture.serialization.find_serializer_for(&message).map(|bound| bound.class_name().to_owned());
  assert_eq!(error.expect_err("no serializer is bound").kind(), SerializationErrorKind::NotSerializable);
  let refusal = fixture.refusal(MY_MESSAGE_V3);
  assert_eq!(refusal.kind(), SerializationErrorKind::IllegalArgument);
  assert!(refusal.message().contains("allow list"), "{refusal}");

  let legacy_reader = rebound("none", &[MY_MESSAGE_V3]);
  assert!(legacy_reader.serialization.find_serializer_for(&message).is_err());
  assert!(legacy_reader.read_empty(MY_MESSAGE_V3).expect("a listed class").is::<MyMessageV3>());
}

/// A setting replaces the binding of `reference.conf` for the same class. Protobuf then reads the class
/// only when it is listed (`ProtobufSerializer.scala:190-192`).
#[test]
fn a_setting_replaces_the_default_binding() {
  let fixture = rebound("bytes", &[]);
  let bound = fixture.serialization.find_serializer_for(&Message::new(my_message())).expect("a bound serializer");
  assert_eq!(bound.identifier(), SerializerId::BYTES);
  assert!(fixture.refusal(MY_MESSAGE_V3).message().contains("allow list"));

  let legacy_reader = rebound("bytes", &[ProtobufTypeRegistry::GENERATED_MESSAGE]);
  assert!(legacy_reader.read_empty(MY_MESSAGE_V3).expect("a listed parent").is::<MyMessageV3>());
}

/// The first name of a type is its manifest, and a name that is given again has the new type.
#[test]
fn a_type_is_written_with_its_first_name() {
  let registry = ProtobufTypeRegistry::default()
    .with_type("Second", &[], empty(), |_| Ok::<_, Infallible>(MaliciousMessage))
    .with_type("First", &[], empty(), |_| Ok::<_, Infallible>(AnotherMessage))
    .with_type("Alias", &[], empty(), |_| Ok::<_, Infallible>(AnotherMessage))
    .with_type("Second", &[], empty(), |_| Ok::<_, Infallible>(AnotherMessage2))
    .with_allowed_classes(["Second", "Alias"]);
  let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(registry)));
  let serializer = fixture.serialization.serializer_by_identity(ProtobufSerializer::DEFAULT_ID).expect("id 2");
  let manifests = serializer.as_string_manifest().expect("a serializer with a manifest");
  assert_eq!(manifests.manifest(&Message::new(AnotherMessage)), "First");
  assert_eq!(manifests.manifest(&Message::new(AnotherMessage2)), "Second");
  assert!(manifests.try_manifest(&Message::new(MaliciousMessage)).is_err());
  assert!(fixture.read_empty("Alias").expect("an allowed name").is::<AnotherMessage>());
  assert!(fixture.refusal("First").message().contains("allow list"));
}

/// A class may come before its superclass, which is a message of its own.
#[test]
fn a_type_may_be_registered_before_its_concrete_parent() {
  let registry = ProtobufTypeRegistry::default()
    .with_type("Child", &["Parent"], empty(), |_| Ok::<_, Infallible>(AnotherMessage2))
    .with_type("Parent", &[], empty(), |_| Ok::<_, Infallible>(AnotherMessage))
    .with_allowed_classes(["Parent"]);
  let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(registry)));
  assert!(fixture.read_empty("Child").expect("allowed by its parent").is::<AnotherMessage2>());
  assert!(fixture.read_empty("Parent").expect("an allowed class").is::<AnotherMessage>());
  let types = fixture.serialization.types();
  let [child, parent] = ["Child", "Parent"].map(|name| types.by_name(name).expect("a registered class"));
  assert!(types.is_assignable_from(parent, child));
}
