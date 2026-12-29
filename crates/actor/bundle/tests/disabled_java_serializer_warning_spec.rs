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

//! Ported from Pekko v2.0.0:
//! `actor-tests/src/test/scala/org/apache/pekko/serialization/DisabledJavaSerializerWarningSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  bytes::{byte_iterator::ByteOrder, ByteBuffer},
  serialization::{
    setup::SerializationSetup, SerializationErrorKind, SerializationExtension, SerializationSettings, SerializerId,
  },
};
use fraktor_testkit::{
  event_filter::EventFilter, fraktorspec::FraktorSpec, test_actors::EchoActor, test_kit_extension::TestTimeFactor,
};

const SERIALIZABLE: &str = "java.io.Serializable";
const LIST: &str = "scala.collection.immutable.$colon$colon";
const MSG: &str = "org.apache.pekko.serialization.DisabledJavaSerializerWarningSpec$Msg";
const OUTGOING: &str = "Outgoing message attempted to use Java Serialization";
const INCOMING: &str = "Incoming message attempted to use Java Serialization";

/// Stands for a Scala `List`, which is `Serializable` and comes from outside Pekko.
struct List;

#[derive(Clone, Debug, PartialEq)]
struct Msg(&'static str);

fn spec() -> FraktorSpec {
  let types = SerializationSetup::new(|cx| {
    cx.types().register::<List>(LIST);
    cx.types().declare_subclass(LIST, SERIALIZABLE);
    cx.types().register::<Msg>(MSG);
    cx.types().declare_subclass(MSG, SERIALIZABLE);
    Vec::new()
  });
  let settings = SerializationSettings::default()
    .with_serialize_messages(true)
    .with_no_verification_prefixes(&[])
    .with_warn_about_java_serializer_usage(true);
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(types);
  FraktorSpec::with_setup("DisabledJavaSerializerWarningSpec", setup)
}

// DisabledJavaSerializer warning must: be logged for suspicious messages
#[test]
fn a_message_from_outside_pekko_is_refused_with_a_warning() {
  let mut spec = spec();
  spec.intercept(&EventFilter::warning().start(OUTGOING).with_occurrences(1), |spec| {
    let echo = spec.system_mut().actor_of(EchoActor::props());
    echo.tell(List, spec.test_actor());
    let silence = TestTimeFactor::from_env().dilated(Duration::from_millis(300));
    spec.test_kit_mut().expect_no_message(silence);
  });
  spec.terminate();
}

// DisabledJavaSerializer warning must: be skipped for well known local messages
#[test]
fn a_message_of_pekko_arrives_without_a_warning() {
  let mut spec = spec();
  spec.intercept(&EventFilter::warning().start(OUTGOING).with_occurrences(0), |spec| {
    let echo = spec.system_mut().actor_of(EchoActor::props());
    echo.tell(Msg("a"), spec.test_actor());
    assert_eq!(spec.expect_msg_type::<Msg>(), Msg("a"));
  });
  spec.terminate();
}

// DisabledJavaSerializer warning must: log and throw exception for erroneous incoming messages when Java Serialization
// is off
#[test]
fn an_incoming_message_is_refused_with_a_warning() {
  let mut spec = spec();
  spec.intercept(&EventFilter::warning().start(INCOMING).with_occurrences(1), |spec| {
    let serialization = spec.system().extension(&SerializationExtension).expect("the system started");
    let mut buffer = ByteBuffer::allocate(128).with_order(ByteOrder::LittleEndian);
    let refused = serialization.deserialize_buffer(&mut buffer, SerializerId::JAVA, "").unwrap_err();
    assert_eq!(refused.kind(), SerializationErrorKind::JavaSerializationDisabled);
  });
  spec.terminate();
}
