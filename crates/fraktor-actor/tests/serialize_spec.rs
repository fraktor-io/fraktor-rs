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

// Ported from Pekko v2.0.0:
//   actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala

mod serialization_support {
  mod fixture;

  pub(super) use fixture::{serializer, start, startup_failure};
}

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext},
  bytes::{byte_iterator::ByteOrder, ByteBuffer},
  message::Message,
  serialization::{
    SerializableTypes, Serialization, SerializationErrorKind, SerializationExtension, SerializationSettings,
    SerializationSetup, SerializerId,
  },
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec};
use serialization_support::{serializer, start, startup_failure};

const BYTE_ARRAY: &str = "org.apache.pekko.serialization.ByteArraySerializer";
const NOOP: &str = "org.apache.pekko.serialization.NoopSerializer";
const NOOP_SAME_ID: &str = "org.apache.pekko.serialization.NoopSerializerSameId";
const DEADLOCK: &str = "org.apache.pekko.serialization.DeadlockSerializer";
const PLAIN_MESSAGE: &str = "org.apache.pekko.serialization.SerializationTests$PlainMessage";
const LONG: &str = "org.apache.pekko.serialization.LongSerializer";
const INT: &str = "org.apache.pekko.serialization.IntSerializer";
const STRING: &str = "org.apache.pekko.serialization.StringSerializer";
const BYTE_STRING: &str = "org.apache.pekko.serialization.ByteStringSerializer";

fn extension(system: &ActorSystem) -> Arc<Serialization> {
  system.extension(&SerializationExtension).expect("the library extension is loaded at startup")
}

struct LocalActor;
struct PlainMessage;
struct Object;

impl Actor for LocalActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn reject_actor(system: &ActorSystem) {
  let serialization = extension(system);
  let error = serialization.find_serializer_for(&Message::new(LocalActor)).err().expect("actor is not serializable");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

// Serialization: not serialize ActorCell
#[test]
fn does_not_serialize_actor_cell() {
  reject_actor(&start("SerializeSpec", ActorSystemSetup::empty()));
}

// Serialization: throw java.io.NotSerializableException when no binding
#[test]
fn rejects_a_type_without_a_binding() {
  let system = start("SerializeSpec", ActorSystemSetup::empty());
  let mut types = SerializableTypes::default();
  let local_actor = types.register::<LocalActor>("org.apache.pekko.actor.Actor");
  let error = extension(&system).serializer_for(&local_actor).err().expect("missing binding");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  assert!(error.message().contains(local_actor.name()));
}

// Serialization: use ByteArraySerializer for byte arrays
#[test]
fn byte_array_serializer_round_trips_bytes_and_rejects_other_values() {
  let system = start("SerializeSpec", ActorSystemSetup::empty());
  let serialization = extension(&system);
  let serializer = serialization.find_serializer_for(&Message::new(Vec::<u8>::new())).unwrap();
  assert_eq!(serializer.class_name(), BYTE_ARRAY);
  for sample in [b"foo".as_slice(), b""] {
    let bytes = serializer.to_binary(&Message::new(sample.to_vec())).unwrap();
    let decoded = serialization.deserialize(&bytes, serializer.identifier(), "").unwrap();
    assert_eq!(decoded.downcast_ref::<Vec<u8>>().unwrap(), sample);
  }
  let error = serializer.to_binary(&Message::new(String::from("pigdog"))).unwrap_err();
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert_eq!(error.message(), format!("{BYTE_ARRAY} only serializes byte arrays, not [java.lang.String]"));
}

// Serialization: support ByteBuffer serialization for byte arrays
#[test]
fn byte_array_serializer_writes_at_the_buffer_position_and_reads_the_remainder() {
  let system = start("SerializeSpec", ActorSystemSetup::empty());
  let serialization = extension(&system);
  let serializer = serialization.find_serializer_for(&Message::new(b"abcdef".to_vec())).unwrap();
  let byte_serializer = serializer.as_byte_buffer().unwrap();
  let mut buffer = ByteBuffer::allocate(128).with_order(ByteOrder::LittleEndian);
  byte_serializer.to_binary_into(&Message::new(b"abcdef".to_vec()), &mut buffer).unwrap();
  assert_eq!(buffer.position(), 6);
  buffer.flip();
  let decoded = serialization.deserialize_buffer(&mut buffer, serializer.identifier(), "").unwrap();
  assert_eq!(buffer.remaining(), 0);
  assert_eq!(decoded.downcast_ref::<Vec<u8>>().unwrap(), b"abcdef");

  let error = byte_serializer.to_binary_into(&Message::new(String::from("pigdog")), &mut buffer).unwrap_err();
  assert_eq!(error.kind(), SerializationErrorKind::IllegalArgument);
  assert_eq!(error.message(), format!("{BYTE_ARRAY} only serializes byte arrays, not [java.lang.String]"));
}

// Serialization: detect duplicate serializer ids
#[test]
fn rejects_distinct_serializers_with_the_same_id_at_startup() {
  let text = startup_failure(|| {
    let setup = SerializationSetup::new(|cx| {
      cx.types().register::<u32>("org.apache.pekko.serialization.SerializationTests$Person");
      cx.types().register::<u64>("org.apache.pekko.serialization.SerializationTests$Address");
      Vec::new()
    })
    .with_named_factory(NOOP, |_| serializer(9999, NOOP))
    .with_named_factory(NOOP_SAME_ID, |_| serializer(9999, NOOP_SAME_ID));
    let config = SerializationSettings::default()
      .with_serializer("test", NOOP)
      .with_serializer("test-same", NOOP_SAME_ID)
      .with_binding("org.apache.pekko.serialization.SerializationTests$Person", "test")
      .with_binding("org.apache.pekko.serialization.SerializationTests$Address", "test-same");
    start("SerializeSpec", ActorSystemSetup::empty().with_setup(config).with_setup(setup))
  });
  assert!(text.contains("IllegalArgumentException"));
  assert!(text.contains("Serializer identifier [9999]"));
  assert!(text.contains("is not unique"));
}

fn assert_default_byte_array_binding(system: &ActorSystem) {
  let serialization = extension(system);
  let serializer = serialization.find_serializer_for(&Message::new(Vec::<u8>::new())).unwrap();
  assert_eq!(serializer.class_name(), BYTE_ARRAY);
  assert_eq!(serializer.identifier(), SerializerId::BYTES);
  assert!(serialization
    .bindings()
    .iter()
    .any(|(ty, ser)| ty.name() == "[B" && ser.identifier() == SerializerId::BYTES));
}

fn assert_unsupported_class(system: &ActorSystem) {
  let ty = SerializableTypes::default().register::<Object>("java.lang.Object");
  let error = extension(system).serializer_for(&ty).err().expect("Object has no binding");
  assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
}

fn allow_java_setup() -> ActorSystemSetup {
  let setup = SerializationSetup::new(|cx| {
    cx.types().register::<PlainMessage>(PLAIN_MESSAGE);
    Vec::new()
  })
  .with_named_factory(NOOP, |_| serializer(9999, NOOP));
  let config = SerializationSettings::default().with_serializer("test", NOOP).with_binding(PLAIN_MESSAGE, "test");
  ActorSystemSetup::empty().with_setup(config).with_setup(setup)
}

fn allow_java_fixture() -> ActorSystem {
  start("AllowJavaSerializationSpec", allow_java_setup())
}

// `serializerMustBe(classOf[...], ...)` for the classes of the primitive bindings.
fn assert_primitive_bindings(system: &ActorSystem) {
  let serialization = extension(system);
  for (class, expected) in [
    ("java.lang.Long", LONG),
    ("java.lang.Integer", INT),
    ("java.lang.String", STRING),
    ("org.apache.pekko.util.ByteString$ByteString1", BYTE_STRING),
    ("org.apache.pekko.util.ByteString$ByteString1C", BYTE_STRING),
    ("org.apache.pekko.util.ByteString$ByteString2", BYTE_STRING),
    ("org.apache.pekko.util.ByteString$ByteStrings", BYTE_STRING),
  ] {
    let ty = serialization.types().by_name(class).expect("reference.conf names the class");
    assert_eq!(serialization.serializer_for(ty).unwrap().class_name(), expected, "{class}");
  }
}

// Serialization settings from reference.conf: declare Array[Byte] to use ByteArraySerializer
#[test]
fn reference_configuration_binds_byte_arrays() {
  assert_default_byte_array_binding(&start("ReferenceSerializationSpec", ActorSystemSetup::empty()));
}

// Serialization settings from reference.conf: declare Long, Int, String, ByteString to use primitive serializers
#[test]
fn reference_configuration_binds_primitives() {
  assert_primitive_bindings(&start("ReferenceSerializationSpec", ActorSystemSetup::empty()));
}

// Serialization settings from reference.conf: not support serialization for other classes
#[test]
fn reference_configuration_rejects_other_classes() {
  assert_unsupported_class(&start("ReferenceSerializationSpec", ActorSystemSetup::empty()));
}

// Serialization settings with allow-java-serialization = on: declare Array[Byte] to use ByteArraySerializer
#[test]
fn byte_array_binding_is_independent_of_java_serialization() {
  assert_default_byte_array_binding(&allow_java_fixture());
}

// Serialization settings with allow-java-serialization = on: declare Long, Int, String, ByteString to use primitive
// serializers
#[test]
fn primitive_bindings_are_independent_of_java_serialization() {
  assert_primitive_bindings(&allow_java_fixture());
}

// Serialization settings with allow-java-serialization = on: not log warning when serializing classes from java.lang
// package
#[test]
fn resolving_a_java_lang_class_logs_no_java_serializer_warning() {
  let mut spec = FraktorSpec::with_setup("AllowJavaSerializationSpec", allow_java_setup());
  let filter = EventFilter::warning().start("Using the Java serializer for class").with_occurrences(0);
  spec.intercept(&filter, |spec| {
    let serialization = extension(spec.system());
    let string = serialization.types().by_name("java.lang.String").expect("reference.conf names java.lang.String");
    assert_eq!(serialization.serializer_for(string).unwrap().class_name(), STRING);
  });
  spec.terminate();
}

// Serialization settings with allow-java-serialization = on: not support serialization for other classes
#[test]
fn unsupported_classes_have_no_serializer_with_the_allow_java_fixture() {
  assert_unsupported_class(&allow_java_fixture());
}

// Serialization settings with allow-java-serialization = on: not serialize ActorCell
#[test]
fn actor_cells_have_no_serializer_with_the_allow_java_fixture() {
  reject_actor(&allow_java_fixture());
}

// SerializationExtension: not be accessed from constructor of serializer
#[test]
fn rejects_reentry_from_a_serializer_factory_at_startup() {
  let text = startup_failure(|| {
    let setup = SerializationSetup::new(|_| Vec::new()).with_named_factory(DEADLOCK, |cx| {
      let error = cx.system().extension(&SerializationExtension).err().expect("reentrant lookup must fail");
      assert_eq!(error.cause_name(), "IllegalStateException");
      serializer(9999, DEADLOCK)
    });
    let config = SerializationSettings::default().with_serializer("test", DEADLOCK);
    start("SerializerDeadlockSpec", ActorSystemSetup::empty().with_setup(config).with_setup(setup))
  });
  assert!(text.contains("SerializationExtension from its constructor"));
}
