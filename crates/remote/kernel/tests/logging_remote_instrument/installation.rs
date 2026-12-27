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

//! When the instrument is installed, and which class it names for a message.

use std::{
  any::{type_name, TypeId},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_selection::ActorSelectionMessage,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    logging::LogLevel,
    Dropped, UnhandledMessage,
  },
  message::{Message, MessageEnvelope},
  routing::{consistent_hashing::ConsistentHashableEnvelope, Broadcast},
  sync::Arc as KernelArc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  compression::{CompressionMessage, CompressionTable, TableKind},
  control::{HandshakeReq, HandshakeRsp, UniqueAddress},
  handshake::HandshakeMessage,
  instrument::{
    InstrumentError, InstrumentedMessage, LoggingRemoteInstrument, RemoteInstrument, RemoteInstruments, RemoteMessage,
  },
  quarantine::Quarantined,
  system_message::{SystemDeliveryMessage, SystemMessageEnvelope},
};
use fraktor_remote_kernel_domain::{
  compression_table::TableVersion,
  instrument_metadata::InstrumentId,
  system_message::{ReplyKind, SeqNo},
};
use fraktor_remote_testkit::FakeClock;

use super::{logged, settings, LoggedConnection, Text};
use crate::support::start_system;

fn text_class(_: &String) -> &'static str {
  "text"
}

fn user(text: &String) -> InstrumentedMessage<'_, String> {
  InstrumentedMessage { recipient: None, message: RemoteMessage::User(text), sender: None }
}

/// An instrument of the user that fails to record a sent message.
struct Failing;

impl RemoteInstrument<String> for Failing {
  fn identifier(&self) -> InstrumentId {
    InstrumentId::new(10).expect("an identifier")
  }

  fn write_metadata(
    &mut self,
    _: &InstrumentedMessage<'_, String>,
    write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    write(b"m");
    Ok(())
  }

  fn message_sent(
    &mut self,
    _: &InstrumentedMessage<'_, String>,
    _: usize,
    _: Duration,
  ) -> Result<(), InstrumentError> {
    Err(InstrumentError::new("no room"))
  }

  fn read_metadata(&mut self, _: &InstrumentedMessage<'_, String>, _: &[u8]) -> Result<(), InstrumentError> {
    Ok(())
  }

  fn message_received(
    &mut self,
    _: &InstrumentedMessage<'_, String>,
    _: usize,
    _: Duration,
  ) -> Result<(), InstrumentError> {
    Ok(())
  }
}

// `RemoteInstrument.scala:473-476`.
#[test]
fn the_instrument_is_installed_when_the_setting_is_on() {
  let system = start_system();
  let created =
    |threshold| RemoteInstruments::create(&system, &settings(threshold), Vec::new(), text_class, FakeClock::default());
  assert!(created(None).is_empty(), "`off` installs nothing");
  assert!(!created(Some(0)).is_empty(), "a threshold of 0 is not `off`");
  assert!(!created(Some(1000)).times_serialization());
  assert_eq!(LoggedConnection::in_default_system(None).send(Text, 100_000), [""; 0]);
}

// `RemoteInstrument.scala:195-196,474`: the instrument stands next to the configured ones, and a failure of
// one of them goes to the log of the system at debug level.
#[test]
fn the_configured_instruments_stay() {
  let mut system = start_system();
  system.event_stream().set_log_level(LogLevel::Debug);
  let lines = logged(&mut system);
  let configured: Vec<Box<dyn RemoteInstrument<String>>> = vec![Box::new(Failing)];
  let mut instruments =
    RemoteInstruments::create(&system, &settings(Some(5)), configured, text_class, FakeClock::default());
  let text = "text".to_owned();
  assert_eq!(instruments.serialize(&user(&text), 100).expect("metadata").len(), 5, "only the configured one writes");
  instruments.message_sent(&user(&text), 5, Duration::ZERO);
  instruments.message_received(&user(&text), 50, Duration::ZERO);
  let protocol = system.guardian().path().root().address().protocol().to_owned();
  assert_eq!(
    *lines.lock().expect("lines"),
    [
      format!(
        "info LoggingRemoteInstrument({protocol}://serializers): Payload size for [text] is [5] bytes. Sent to null"
      ),
      format!(
        "debug RemoteInstruments({protocol}://serializers): Message sent in RemoteInstrument 10 failed with no room"
      ),
    ]
  );
}

// `RemoteInstrument.scala:124`.
#[test]
fn the_identifier_is_1() {
  let system = start_system();
  assert_eq!(LoggingRemoteInstrument::new(&system, 1000, text_class).identifier().value(), 1);
}

// `ArterySettings.scala:88-91`: `toInt` keeps the lowest 32 bits.
#[test]
#[cfg(target_pointer_width = "64")]
fn a_threshold_beyond_an_int_keeps_its_lowest_bits() {
  let mut connection = LoggedConnection::in_default_system(Some((1 << 32) + 1000));
  assert_eq!(connection.send(Text, 999), [""; 0]);
  assert_eq!(connection.send(Text, 1000), [connection.first::<Text>(1000)]);
  let mut connection = LoggedConnection::in_default_system(Some(1 << 31));
  assert_eq!(connection.send(Text, 500), [connection.first::<Text>(500)]);
}

fn address(uid: u64) -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "sys", "localhost", 2551), uid)
}

// `RemoteInstrument.scala:136-139`: each class of Pekko has a maximum of its own.
#[test]
fn a_message_of_artery_has_the_name_of_its_class_in_pekko() {
  const ARTERY: &str = "org.apache.pekko.remote.artery";
  let mut system = start_system();
  let lines = logged(&mut system);
  let mut instruments =
    RemoteInstruments::create(&system, &settings(Some(10)), Vec::new(), text_class, FakeClock::default());
  let handshake = [
    HandshakeMessage::Request(HandshakeReq::new(address(1), address(2).address().clone())),
    HandshakeMessage::Response(HandshakeRsp::new(address(1))),
  ];
  let quarantined = Quarantined::new(address(1), address(2));
  let version = TableVersion::from_wire(1).expect("a version");
  let compression = [TableKind::ActorRef, TableKind::Manifest].map(|kind| {
    let table = CompressionTable::new(2, version, vec![(KernelArc::from("entry"), 0)]);
    [
      CompressionMessage::Advertisement { kind, from: address(1), table },
      CompressionMessage::Ack { kind, from: address(1), version },
    ]
  });
  let system_messages = [
    SystemDeliveryMessage::Envelope {
      envelope: SystemMessageEnvelope::new(SeqNo::FIRST, "text".to_owned()),
      ack_reply_to: address(1),
    },
    SystemDeliveryMessage::Reply { kind: ReplyKind::Ack, seq_no: SeqNo::FIRST, from: address(1) },
    SystemDeliveryMessage::Reply { kind: ReplyKind::Nack, seq_no: SeqNo::FIRST, from: address(1) },
  ];
  let messages = (handshake.iter().map(RemoteMessage::Handshake))
    .chain([RemoteMessage::Quarantined(&quarantined)])
    .chain(compression.iter().flatten().map(RemoteMessage::Compression))
    .chain(system_messages.iter().map(RemoteMessage::System));
  for message in messages {
    let message = InstrumentedMessage { recipient: None, message, sender: None };
    instruments.message_sent(&message, 10, Duration::ZERO);
    instruments.message_sent(&message, 11, Duration::ZERO);
  }
  let names = [
    "OutboundHandshake$HandshakeReq",
    "OutboundHandshake$HandshakeRsp",
    "Quarantined",
    "compress.CompressionProtocol$ActorRefCompressionAdvertisement",
    "compress.CompressionProtocol$ActorRefCompressionAdvertisementAck",
    "compress.CompressionProtocol$ClassManifestCompressionAdvertisement",
    "compress.CompressionProtocol$ClassManifestCompressionAdvertisementAck",
    "SystemMessageDelivery$SystemMessageEnvelope",
    "SystemMessageDelivery$Ack",
    "SystemMessageDelivery$Nack",
  ];
  let expected = names.map(|name| format!("Payload size for [{ARTERY}.{name}] is [10] bytes. Sent to null"));
  let lines = lines.lock().expect("lines");
  let texts: Vec<_> = lines.iter().map(|line| line.split_once(": ").expect("a source").1).collect();
  assert_eq!(texts, expected);
}

/// What a typed actor receives: an envelope that stands for the message inside.
struct Typed;

impl MessageEnvelope for Typed {
  type Message = Text;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<Text>()
  }
}

// `RemoteInstrument.scala:137`, for the messages that extend `WrappedMessage`.
#[test]
fn a_wrapped_message_is_named_by_the_message_inside() {
  let system = start_system();
  let nobody = system.dead_letters();
  let text = || Message::new(Text(0));
  let wrapped = [
    text(),
    Message::from_envelope(Typed),
    Message::new(ActorSelectionMessage::new(text(), Vec::new(), false)),
    Message::new(Broadcast::new(Text(0))),
    Message::new(ConsistentHashableEnvelope::from_message(text(), "key")),
    Message::new(DeadLetter::new(Text(0), nobody.clone(), nobody.clone())),
    Message::new(SuppressedDeadLetter::new(Text(0), nobody.clone(), nobody.clone())),
    Message::new(Dropped::new(Text(0), "full", None, nobody.clone())),
    Message::new(UnhandledMessage::new(Text(0), nobody.clone(), nobody)),
  ];
  for message in &wrapped {
    let class = LoggingRemoteInstrument::<Message>::user_class(message);
    assert_eq!(class, type_name::<Text>(), "{}", message.payload_type_name());
  }
  let twice = Message::new(Broadcast::new(Broadcast::new(Text(0))));
  assert_eq!(LoggingRemoteInstrument::<Message>::user_class(&twice), type_name::<Broadcast>(), "one wrapper goes");
}
