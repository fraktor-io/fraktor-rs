// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A setting replaces a binding of `remote/reference.conf`, as one in `application.conf` does.

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{Serialization, SerializationErrorKind, SerializationSettings},
};
use fraktor_remote_kernel::kernel::serialization::artery::Flush;

use crate::{start_system_with, Fixture};

const ARTERY_MESSAGE: &str = "org.apache.pekko.remote.artery.ArteryMessage";
const SERIALIZABLE: &str = "java.io.Serializable";
const THROWABLE: &str = "java.lang.Throwable";

const BYTES: &str = "org.apache.pekko.serialization.ByteArraySerializer";
const DISABLED_JAVA: &str = "org.apache.pekko.serialization.DisabledJavaSerializer";

/// The control messages, which `ArteryMessage` binds (`Control.scala:36-80`, `RemoteWatcher.scala:56-57`,
/// `SystemMessageDelivery.scala:52-55`, `Handshake.scala`, `CompressionProtocol.scala`).
const CONTROL_MESSAGES: [&str; 16] = [
  "org.apache.pekko.remote.artery.Quarantined",
  "org.apache.pekko.remote.artery.ActorSystemTerminating",
  "org.apache.pekko.remote.artery.ActorSystemTerminatingAck",
  "org.apache.pekko.remote.artery.Flush$",
  "org.apache.pekko.remote.artery.FlushAck",
  "org.apache.pekko.remote.artery.OutboundHandshake$HandshakeReq",
  "org.apache.pekko.remote.artery.OutboundHandshake$HandshakeRsp",
  "org.apache.pekko.remote.artery.compress.CompressionProtocol$ActorRefCompressionAdvertisement",
  "org.apache.pekko.remote.artery.compress.CompressionProtocol$ActorRefCompressionAdvertisementAck",
  "org.apache.pekko.remote.artery.compress.CompressionProtocol$ClassManifestCompressionAdvertisement",
  "org.apache.pekko.remote.artery.compress.CompressionProtocol$ClassManifestCompressionAdvertisementAck",
  "org.apache.pekko.remote.artery.SystemMessageDelivery$SystemMessageEnvelope",
  "org.apache.pekko.remote.artery.SystemMessageDelivery$Ack",
  "org.apache.pekko.remote.artery.SystemMessageDelivery$Nack",
  "org.apache.pekko.remote.RemoteWatcher$ArteryHeartbeat$",
  "org.apache.pekko.remote.RemoteWatcher$ArteryHeartbeatRsp",
];

/// The other rows of `reference.conf:30-97` whose values are `java.io.Serializable` in Pekko.
const SERIALIZABLE_ROWS: [&str; 25] = [
  "org.apache.pekko.actor.ActorSelectionMessage",
  "org.apache.pekko.remote.DaemonMsgCreate",
  "org.apache.pekko.dispatch.sysmsg.SystemMessage",
  "org.apache.pekko.protobufv3.internal.GeneratedMessage",
  "com.google.protobuf.GeneratedMessage",
  "scalapb.GeneratedMessage",
  "org.apache.pekko.actor.Identify",
  "org.apache.pekko.actor.ActorIdentity",
  "scala.Option",
  "org.apache.pekko.actor.Status$Status",
  "org.apache.pekko.actor.ActorRef",
  "org.apache.pekko.actor.PoisonPill$",
  "org.apache.pekko.actor.Kill$",
  "org.apache.pekko.remote.RemoteWatcher$Heartbeat$",
  "org.apache.pekko.remote.RemoteWatcher$HeartbeatRsp",
  "org.apache.pekko.Done",
  "org.apache.pekko.NotUsed",
  "org.apache.pekko.actor.Address",
  "org.apache.pekko.remote.UniqueAddress",
  "org.apache.pekko.actor.LocalScope$",
  "org.apache.pekko.remote.RemoteScope",
  "com.typesafe.config.Config",
  "org.apache.pekko.routing.FromConfig",
  "org.apache.pekko.routing.DefaultResizer",
  "org.apache.pekko.routing.Pool",
];

/// The failures that `ThrowableTypeRegistry` knows by default. `AskTimeoutException` has no row, and its
/// superclass `TimeoutException` binds it.
const FAILURES: [&str; 7] = [
  "org.apache.pekko.actor.ActorInitializationException",
  "org.apache.pekko.actor.ActorKilledException",
  "org.apache.pekko.actor.InvalidActorNameException",
  "org.apache.pekko.actor.InvalidMessageException",
  "java.util.concurrent.TimeoutException",
  "org.apache.pekko.pattern.AskTimeoutException",
  "org.apache.pekko.remote.serialization.ThrowableNotSerializableException",
];

/// The rows whose values are not `java.io.Serializable` (`StatusReply.scala:39`, and the JDK class).
const OTHER_ROWS: [&str; 2] = ["java.util.Optional", "org.apache.pekko.pattern.StatusReply"];

type Found = Result<String, SerializationErrorKind>;

fn serializer_of(message: Message, settings: SerializationSettings) -> Found {
  let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(settings)));
  let found = fixture.serialization.find_serializer_for(&message);
  found.map(|serializer| String::from(serializer.class_name())).map_err(|error| error.kind())
}

fn serializer_of_class(serialization: &Serialization, class: &str) -> Found {
  let ty = serialization.types().by_name(class).unwrap_or_else(|| panic!("remoting registers [{class}]"));
  let found = serialization.serializer_for(ty);
  found.map(|serializer| String::from(serializer.class_name())).map_err(|error| error.kind())
}

/// The settings for `java.io.Serializable`, each with what a class falls back to: the default row of
/// `actor/src/main/resources/reference.conf:866`, a serializer of the application, and no row.
fn fallbacks() -> [(SerializationSettings, Found); 3] {
  let settings = SerializationSettings::default;
  [
    (settings(), Ok(DISABLED_JAVA.to_owned())),
    (settings().with_binding(SERIALIZABLE, "bytes"), Ok(BYTES.to_owned())),
    (settings().with_binding(SERIALIZABLE, "none"), Err(SerializationErrorKind::NotSerializable)),
  ]
}

#[test]
fn a_setting_for_artery_message_takes_every_control_message() {
  let settings = SerializationSettings::default().with_binding(ARTERY_MESSAGE, "bytes");
  let serializer = serializer_of(Message::new(Flush), settings);
  assert_eq!(serializer.as_deref(), Ok(BYTES));
}

/// `Serialization.scala:463-466` leaves out a row with the alias `none`, so the row of a supertype binds
/// the class (`:317-324`).
#[test]
fn without_the_row_of_artery_message_flush_has_the_serializer_of_serializable() {
  for (settings, expected) in fallbacks() {
    assert_eq!(serializer_of(Message::new(Flush), settings.with_binding(ARTERY_MESSAGE, "none")), expected);
  }
}

#[test]
fn without_the_rows_of_remoting_each_serializable_class_has_the_serializer_of_serializable() {
  for (settings, expected) in fallbacks() {
    let rows = SERIALIZABLE_ROWS.iter().chain(&OTHER_ROWS).chain([&ARTERY_MESSAGE]);
    let settings = rows.fold(settings, |settings, row| settings.with_binding(row, "none"));
    let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(settings)));
    let found = |class: &&'static str| (*class, serializer_of_class(&fixture.serialization, class));

    let serializable: Vec<_> = CONTROL_MESSAGES.iter().chain(&SERIALIZABLE_ROWS).map(found).collect();
    let wrong: Vec<_> = serializable.iter().filter(|(_, serializer)| *serializer != expected).collect();
    assert!(wrong.is_empty(), "expected {expected:?}, found {wrong:#?}");

    let others = OTHER_ROWS.each_ref().map(found);
    assert_eq!(others, OTHER_ROWS.map(|class| (class, Err(SerializationErrorKind::NotSerializable))));
  }
}

/// Removes the own rows of the failures, and returns what each of them has then.
fn failures_without_rows(settings: SerializationSettings) -> [(&'static str, Found); 7] {
  let settings = FAILURES.iter().fold(settings, |settings, row| settings.with_binding(row, "none"));
  let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(settings)));
  FAILURES.map(|class| (class, serializer_of_class(&fixture.serialization, class)))
}

/// `reference.conf:112` binds `java.lang.Throwable`, which is more specific than `java.io.Serializable`.
#[test]
fn a_failure_without_a_row_has_the_java_serializer_whatever_serializable_is_bound_to() {
  for (settings, _) in fallbacks() {
    let expected = FAILURES.map(|class| (class, Ok(DISABLED_JAVA.to_owned())));
    assert_eq!(failures_without_rows(settings), expected);
  }
}

/// A setting replaces the row of `java.lang.Throwable`, and `none` leaves the one of its supertype.
#[test]
fn a_setting_for_throwable_takes_every_failure_without_a_row() {
  for (settings, _) in fallbacks() {
    let expected = FAILURES.map(|class| (class, Ok(BYTES.to_owned())));
    assert_eq!(failures_without_rows(settings.with_binding(THROWABLE, "bytes")), expected);
  }
  for (settings, fallback) in fallbacks() {
    let expected = FAILURES.map(|class| (class, fallback.clone()));
    assert_eq!(failures_without_rows(settings.with_binding(THROWABLE, "none")), expected);
  }
}

#[test]
fn a_setting_for_throwable_takes_no_failure_that_remoting_binds() {
  for throwable in ["java", "bytes", "none"] {
    let settings = SerializationSettings::default().with_binding(THROWABLE, throwable);
    let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(settings)));
    for class in FAILURES {
      let serializer = serializer_of_class(&fixture.serialization, class);
      assert_eq!(serializer.as_deref(), Ok("org.apache.pekko.remote.serialization.MiscMessageSerializer"), "{class}");
    }
  }
}

/// A row of remoting is more specific than the one of `java.io.Serializable` (`Serialization.scala:510-523`).
#[test]
fn a_binding_of_serializable_takes_no_class_that_remoting_binds() {
  let settings = SerializationSettings::default().with_binding(SERIALIZABLE, "bytes");
  let fixture = Fixture::of(start_system_with(ActorSystemSetup::empty().with_setup(settings)));
  for class in CONTROL_MESSAGES.iter().chain(&SERIALIZABLE_ROWS).chain(&OTHER_ROWS) {
    let serializer = serializer_of_class(&fixture.serialization, class).expect("a row of remoting");
    assert!(serializer.starts_with("org.apache.pekko.remote.serialization."), "{class}: {serializer}");
  }
}

#[test]
fn the_alias_none_removes_a_binding_of_remoting() {
  let address = || Message::new(Address::new("pekko", "peer"));
  let bound = serializer_of(address(), SerializationSettings::default());
  assert_eq!(bound.as_deref(), Ok("org.apache.pekko.remote.serialization.MiscMessageSerializer"));

  let settings = SerializationSettings::default().with_binding("org.apache.pekko.actor.Address", "none");
  assert_eq!(serializer_of(address(), settings).as_deref(), Ok(DISABLED_JAVA));
}
