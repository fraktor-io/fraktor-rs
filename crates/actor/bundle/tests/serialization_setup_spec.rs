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
//   actor-tests/src/test/scala/org/apache/pekko/serialization/SerializationSetupSpec.scala

use std::sync::Arc;

use crate::serialization_support::{serializer, start, startup_failure};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  bytes::ByteBuffer,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    SerializationErrorKind, SerializationExtension, SerializationSettings, Serializer, SerializerId,
  },
};
use fraktor_testkit::{event_filter::EventFilter, fraktorspec::FraktorSpec};

const CONFIGURATION_DUMMY: &str = "org.apache.pekko.serialization.ConfigurationDummy";
const PROGRAMMATIC_DUMMY: &str = "org.apache.pekko.serialization.ProgrammaticDummy";
const SERIALIZABLE_DUMMY: &str = "org.apache.pekko.serialization.SerializationSetupSpec$SerializableDummy";
const FAKE_SERIALIZER: &str = "org.apache.pekko.serialization.FakeSerializer";

struct ProgrammaticDummy;
struct ConfigurationDummy;
struct SerializableDummy;

fn programmatic_system() -> (ActorSystem, Arc<dyn Serializer>) {
  let original = serializer(666, FAKE_SERIALIZER);
  let programmatic = Arc::clone(&original);
  let setup = SerializationSetup::new(move |cx| {
    cx.types().register::<ConfigurationDummy>(CONFIGURATION_DUMMY);
    let ty = cx.types().register::<ProgrammaticDummy>(PROGRAMMATIC_DUMMY);
    vec![SerializerDetails::new("test", Arc::clone(&programmatic), vec![ty])]
  });
  let config = SerializationSettings::default().with_binding(CONFIGURATION_DUMMY, "test");
  let system = start("SerializationSetupSpec", ActorSystemSetup::empty().with_setup(config).with_setup(setup));
  (system, original)
}

fn assert_configured_serializer(message: Message) {
  let (system, original) = programmatic_system();
  let serialization = system.extension(&SerializationExtension).unwrap();
  let selected = serialization.find_serializer_for(&message).unwrap();
  assert!(Arc::ptr_eq(&selected, &original));
  assert!(Arc::ptr_eq(&serialization.serializer_by_identity(original.identifier()).unwrap(), &original));
}

// The serialization settings: allow for programmatic configuration of serializers
#[test]
fn looks_up_the_programmatic_binding() {
  assert_configured_serializer(Message::new(ProgrammaticDummy));
}

// The serialization settings: allow a configured binding to hook up to a programmatic serializer
#[test]
fn resolves_a_configured_binding_to_the_programmatic_alias() {
  assert_configured_serializer(Message::new(ConfigurationDummy));
}

// The serialization settings: fail during ActorSystem creation when misconfigured
#[test]
fn startup_fails_when_the_configured_factory_name_cannot_be_found() {
  let text = startup_failure(|| {
    let config = SerializationSettings::default().with_serializer("doe", "john.is.not.here");
    start("SerializationSetupSpec-FailingSystem", ActorSystemSetup::empty().with_setup(config))
  });
  assert!(text.contains("ClassNotFoundException"));
  assert!(text.contains("john.is.not.here"));
}

// Disabling java serialization: disable java serialization also for incoming messages if serializer id usually would have
// found the serializer
#[test]
fn java_serialization_is_disabled_for_incoming_messages_as_well() {
  let setup = SerializationSetup::new(|cx| {
    cx.types().register::<SerializableDummy>(SERIALIZABLE_DUMMY);
    cx.types().declare_subclass(SERIALIZABLE_DUMMY, "java.io.Serializable");
    Vec::new()
  });
  let mut spec = FraktorSpec::with_setup("noJavaSerializationSystem", ActorSystemSetup::empty().with_setup(setup));
  let serialization = spec.system().extension(&SerializationExtension).unwrap();
  let message = Message::new(SerializableDummy);
  let disabled = serialization.find_serializer_for(&message).unwrap();
  assert_eq!(disabled.class_name(), "org.apache.pekko.serialization.DisabledJavaSerializer");
  assert!(!disabled.include_manifest());
  assert!(Arc::ptr_eq(&serialization.serializer_by_identity(SerializerId::JAVA).unwrap(), &disabled));

  // The bytes that Java writes in front of every object stream.
  let bytes = [0xac, 0xed, 0x00, 0x05];
  let incoming = EventFilter::warning().start("Incoming message attempted to use Java Serialization");
  spec.intercept(&incoming.with_occurrences(2), |_| {
    let error = serialization.deserialize(&bytes, SerializerId::JAVA, "").unwrap_err();
    assert_eq!(error.kind(), SerializationErrorKind::JavaSerializationDisabled);
    let mut buffer = ByteBuffer::allocate(bytes.len());
    buffer.put_slice(&bytes).unwrap();
    buffer.flip();
    let error = serialization.deserialize_buffer(&mut buffer, SerializerId::JAVA, "").unwrap_err();
    assert_eq!(error.kind(), SerializationErrorKind::JavaSerializationDisabled);
  });
  let outgoing = EventFilter::warning().start("Outgoing message attempted to use Java Serialization");
  spec.intercept(&outgoing.with_occurrences(2), |_| {
    let error = serialization.serialize(&message).unwrap_err();
    assert_eq!(error.kind(), SerializationErrorKind::JavaSerializationDisabled);
    let buffers = disabled.as_byte_buffer().expect("a ByteBufferSerializer");
    let error = buffers.to_binary_into(&message, &mut ByteBuffer::allocate(8)).unwrap_err();
    assert_eq!(error.kind(), SerializationErrorKind::JavaSerializationDisabled);
  });
  spec.terminate();
}
