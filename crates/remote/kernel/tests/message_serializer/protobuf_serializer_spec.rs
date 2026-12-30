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

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{LogEvent, Warning},
    setup::ActorSystemSetup,
    Props,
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

use crate::{start_system_with, EmptyActor, Fixture};

const SERIALIZED_MESSAGE: &str = "org.apache.pekko.remote.WireFormats$SerializedMessage";
const MY_MESSAGE: &str = "org.apache.pekko.remote.ProtobufProtocol$MyMessage";
const MY_MESSAGE_V3: &str = "org.apache.pekko.remote.protobuf.v3.ProtobufProtocolV3$MyMessageV3";
const ANOTHER_INTERFACE: &str = "ProtobufSerializerSpec$AnotherInterface";
const ANOTHER_BASE: &str = "ProtobufSerializerSpec$AnotherBase";
const RUNNABLE: &str = "java.lang.Runnable";
const OBJECT: &str = "java.lang.Object";

/// `ProtobufProtocol.proto:18-22`, a `proto2` message.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MyMessage {
  id: u64,
  name: String,
  status: bool,
}

impl MyMessage {
  fn write(&self) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(self.id);
    writer.bytes::<2>(self.name.as_bytes());
    writer.varint::<3>(u64::from(self.status));
    writer.finish()
  }

  fn parse(bytes: &[u8]) -> Result<Self, Utf8Error> {
    let name = from_utf8(bytes_of(bytes, 2))?.to_owned();
    Ok(Self { id: varint_of(bytes, 1), name, status: varint_of(bytes, 3) != 0 })
  }
}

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

fn varint_of(message: &[u8], number: u32) -> u64 {
  ControlPayload::Message(message).varint(number).expect("a well-formed message").unwrap_or_default()
}

fn int_of(message: &[u8], number: u32) -> i32 {
  varint_of(message, number) as i32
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
    .with_type(MY_MESSAGE, &[ProtobufTypeRegistry::GENERATED_MESSAGE], total(MyMessage::write), MyMessage::parse)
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
  let classes = SerializationSetup::new(|cx| {
    // Classes that every JVM has, and that no one registers as messages.
    cx.types().register_abstract(RUNNABLE);
    cx.types().register_abstract(OBJECT);
    Vec::new()
  });
  let setup = ActorSystemSetup::empty().with_setup(registry()).with_setup(classes);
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
  let proto2 = MyMessage { id: 1, name: "name".to_owned(), status: true };
  for message in [Message::new(text), Message::new(proto2), Message::new(my_message())] {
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

/// Lines 138-146.
#[test]
fn reject_an_interface_manifest() {
  let error = fixture().refusal(RUNNABLE);
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert!(error.message().contains("allow list"), "{error}");
}

/// Lines 148-154.
#[test]
fn reject_java_lang_object_as_a_manifest() {
  let error = fixture().refusal(OBJECT);
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert!(error.message().contains("allow list"), "{error}");
}

/// A class that no one registered is not found at all (`Serialization.scala:232-235`).
#[test]
fn reject_an_unknown_class_as_a_manifest() {
  let error = fixture().refusal("com.example.Unknown");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  assert_eq!(error.message(), "Cannot find manifest class [com.example.Unknown] for serializer with id [2].");
}

/// Lines 156-162.
#[test]
fn allow_deserialization_of_configured_classes() {
  assert!(fixture().read_empty("AnotherMessage").expect("a listed class").is::<AnotherMessage>());
}

/// Lines 164-170.
#[test]
fn allow_deserialization_of_configured_interfaces() {
  assert!(fixture().read_empty("AnotherMessage2").expect("a listed interface").is::<AnotherMessage2>());
}

/// Lines 172-178.
#[test]
fn allow_deserialization_of_configured_super_classes() {
  assert!(fixture().read_empty("AnotherMessage3").expect("a listed superclass").is::<AnotherMessage3>());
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

/// The setting `none` removes a binding of `reference.conf` (`Serialization.scala:462-466`), so the class has
/// the serializer of `java.io.Serializable`, and only the allow list still admits it
/// (`ProtobufSerializer.scala:179-208`).
#[test]
fn the_setting_none_removes_the_default_binding() {
  let fixture = rebound("none", &[]);
  let message = Message::new(my_message());
  let has_fallback = |fixture: &Fixture| {
    let bound = fixture.serialization.find_serializer_for(&message).expect("the binding of java.io.Serializable");
    assert_eq!(bound.class_name(), "org.apache.pekko.serialization.DisabledJavaSerializer");
  };
  has_fallback(&fixture);
  let refusal = fixture.refusal(MY_MESSAGE_V3);
  assert_eq!(refusal.kind(), SerializationErrorKind::IllegalArgument);
  assert!(refusal.message().contains("allow list"), "{refusal}");

  let legacy_reader = rebound("none", &[MY_MESSAGE_V3]);
  has_fallback(&legacy_reader);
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

/// The address of the system of a [`Fixture`].
fn address() -> Address {
  Address::with_host_port("pekko", "serializers", "127.0.0.1", 25520)
}

fn read_actor_ref(fixture: &Fixture, bytes: &[u8]) -> Result<ActorRef, SerializationError> {
  ProtobufSerializer::deserialize_actor_ref(&fixture.system.downgrade(), Some(&address()), bytes)
}

/// `ActorRefData` (`WireFormats.proto:50-52`) with `path`.
fn actor_ref_data(path: &str) -> Vec<u8> {
  let mut writer = ProtoWriter::new();
  writer.bytes::<1>(path.as_bytes());
  writer.finish()
}

/// `ProtobufSerializer.scala:91-105`. No sender, Pekko's `null`, has an empty path
/// (`ActorRefFormat`), which leads to dead letters.
#[test]
fn an_actor_ref_round_trips_as_actor_ref_data() {
  let mut fixture = Fixture::new();
  let actor = fixture.system.actor_of_named(Props::new(|| EmptyActor), "a").expect("a free name");
  let dead_letters = fixture.system.dead_letters();
  let remote_path = "pekko://peer@10.0.0.2:2552/user/b#7";
  let remote = read_actor_ref(&fixture, &actor_ref_data(remote_path)).expect("a remote reference");
  assert!(!remote.is_local());
  let base = "pekko://serializers@127.0.0.1:25520";
  for (sent, path, expected) in [
    (&actor, format!("{base}/user/a#{}", actor.uid()), &actor),
    (&dead_letters, format!("{base}/deadLetters"), &dead_letters),
    (&remote, remote_path.to_owned(), &remote),
    (&actor.no_sender(), String::new(), &dead_letters),
    // RemoteActorRefProvider.scala:590, ActorPath.scala:427-429.
    (&ActorRef::ignore(), "fraktor://local/ignore".to_owned(), &ActorRef::ignore()),
  ] {
    let bytes = ProtobufSerializer::serialize_actor_ref(&fixture.system.downgrade(), Some(&address()), sent);
    assert_eq!(bytes, actor_ref_data(&path), "{path}");
    assert_eq!(read_actor_ref(&fixture, &bytes).as_ref(), Ok(expected), "{path}");
  }
}

/// `provider.resolveActorRef` keeps what a path led to (`RemoteActorRefProvider.scala:573-582`): a path
/// without a uid goes on leading to the first actor of that name.
#[test]
fn actor_ref_data_is_resolved_through_the_cache_of_the_system() {
  let mut fixture = Fixture::new();
  let bytes = actor_ref_data("pekko://serializers@127.0.0.1:25520/user/a");
  let first = fixture.system.actor_of_named(Props::new(|| EmptyActor), "a").expect("a free name");
  assert_eq!(read_actor_ref(&fixture, &bytes).as_ref(), Ok(&first));
  fixture.system.stop(&first);
  fixture.system.run_until_idle();
  let second = fixture.system.actor_of_named(Props::new(|| EmptyActor), "a").expect("a free name");
  assert_ne!(first, second);
  assert_eq!(read_actor_ref(&fixture, &bytes).as_ref(), Ok(&first));
}

/// `path` is required (`WireFormats.proto:51`).
#[test]
fn malformed_actor_ref_data_is_refused() {
  let fixture = Fixture::new();
  for (bytes, reason) in [
    (b"".as_slice(), "missing required field [path]"),
    (b"\x08\x01", "missing required field [path]"),
    (b"\x12\x01a", "missing required field [path]"),
    (b"\x0a\x05a", "Invalid ActorRef"),
    (b"\x0a", "Invalid ActorRef"),
  ] {
    let error = read_actor_ref(&fixture, bytes).expect_err("no reference");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable, "{bytes:?}");
    assert!(error.message().contains(reason), "{bytes:?}: {error}");
  }
}
