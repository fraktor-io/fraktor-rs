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

//! An outbound connection with the instruments that the settings ask for, and the log they write to.

use std::{
  any::type_name,
  borrow::Cow,
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{Debug, Error, Info, LogEvent, Warning},
  },
  event::EventClass,
  message::Message,
};
use fraktor_remote_domain::framing::{FrameLength, StreamId, TcpMagic};
use fraktor_remote_kernel::kernel::{
  artery::artery_settings::{AdvancedSettings, ArterySettings, ArteryValues},
  connection::OutboundConnection,
  envelope::OutboundEnvelope,
  handshake::{HandshakeOutlet, OutboundItem},
  instrument::{LoggingRemoteInstrument, RemoteInstruments},
};
use fraktor_remote_port::RemoteSerializerPort;
use fraktor_remote_testkit::{FakeClock, FakeTransport};

use crate::support::start_system;

const RECIPIENT: &str = "pekko://remote-sys@localhost:25520/user/destination#77";

/// A message with a payload of so many bytes.
pub(super) struct Text(pub(super) usize);

/// As [`Text`], of another type.
pub(super) struct Number(pub(super) usize);

/// Writes as many bytes as the message says.
struct Padding;

impl RemoteSerializerPort<Message> for Padding {
  type Error = ();

  fn identifier(&self, _: &Message) -> Result<u32, ()> {
    Ok(99)
  }

  fn manifest<'a>(&'a self, _: &'a Message) -> Result<Cow<'a, str>, ()> {
    Ok(Cow::Borrowed("s"))
  }

  fn serialize(&self, message: &Message, write: &mut dyn FnMut(&[u8])) -> Result<(), ()> {
    let text = message.downcast_ref::<Text>().map(|text| text.0);
    let length = text.or_else(|| message.downcast_ref::<Number>().map(|number| number.0)).ok_or(())?;
    write(&vec![0; length]);
    Ok(())
  }

  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Result<Message, ()> {
    Err(())
  }
}

/// The settings with `log-frame-size-exceeding` at `threshold`.
pub(super) fn settings(threshold: Option<usize>) -> ArterySettings {
  let values = ArteryValues { log_frame_size_exceeding: threshold, ..ArteryValues::default() };
  ArterySettings::from_values(values, AdvancedSettings::default()).expect("valid settings")
}

/// Collects what is logged on the event stream of `system` from now on, as `<level> <source>: <text>`.
pub(super) fn logged(system: &mut ActorSystem) -> Arc<Mutex<Vec<String>>> {
  let lines = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&lines);
  let subscriber = system.function_ref("log", move |_, message: Message| {
    let line = |level: &str, event: &dyn LogEvent| {
      format!("{level} {}: {}", event.log_source(), event.message().map(ToString::to_string).unwrap_or_default())
    };
    let line = (message.downcast_ref::<Info>().map(|event| line("info", event)))
      .or_else(|| message.downcast_ref::<Debug>().map(|event| line("debug", event)))
      .or_else(|| message.downcast_ref::<Warning>().map(|event| line("warning", event)))
      .or_else(|| message.downcast_ref::<Error>().map(|event| line("error", event)));
    recorded.lock().expect("lines").extend(line.filter(|line| line.contains("RemoteInstrument")));
  });
  for class in
    [EventClass::of::<Debug>(), EventClass::of::<Info>(), EventClass::of::<Warning>(), EventClass::of::<Error>()]
  {
    assert!(system.event_stream().subscribe(Some(subscriber.clone()), class));
  }
  lines
}

pub(super) struct LoggedConnection {
  pub(super) system: ActorSystem,
  lines: Arc<Mutex<Vec<String>>>,
  connection: OutboundConnection<Message, FakeTransport, Padding>,
  /// The bytes of a frame in front of the payload, without the frame length.
  envelope: usize,
}

impl LoggedConnection {
  pub(super) fn new(mut system: ActorSystem, threshold: Option<usize>) -> Self {
    let class = LoggingRemoteInstrument::<Message>::user_class;
    let instruments = RemoteInstruments::create(&system, &settings(threshold), Vec::new(), class, FakeClock::default());
    let envelope = Self::sent(&mut Self::connection(), Text(0));
    let connection = Self::connection().with_instruments(instruments);
    Self { lines: logged(&mut system), system, connection, envelope }
  }

  /// A connection in a system without a setup of its own.
  pub(super) fn in_default_system(threshold: Option<usize>) -> Self {
    Self::new(start_system(), threshold)
  }

  fn connection() -> OutboundConnection<Message, FakeTransport, Padding> {
    OutboundConnection::new(FakeTransport::new(), Padding, TcpMagic::DEFAULT, StreamId::Ordinary, 1)
  }

  /// Sends `message` and returns the size of its frame without the frame length.
  fn sent<T: Send + Sync + 'static>(
    connection: &mut OutboundConnection<Message, FakeTransport, Padding>,
    message: T,
  ) -> usize {
    let envelope = OutboundEnvelope::new(Message::new(message)).with_recipient(RECIPIENT.into());
    connection.push(OutboundItem::User(envelope));
    let frame = connection.transport().written_chunks().last().expect("a frame on the wire");
    frame.len() - FrameLength::WIDTH
  }

  /// Sends a message whose size on the wire is `bytes`, and returns what is logged of it.
  pub(super) fn send<T: Send + Sync + 'static>(&mut self, message: fn(usize) -> T, bytes: usize) -> Vec<String> {
    assert_eq!(Self::sent(&mut self.connection, message(bytes - self.envelope)), bytes, "the size of the frame");
    mem::take(&mut *self.lines.lock().expect("lines"))
  }

  /// The line for the first message of type `T`.
  pub(super) fn first<T>(&self, bytes: usize) -> String {
    let class = type_name::<T>();
    format!("info {}: Payload size for [{class}] is [{bytes}] bytes. Sent to Actor[{RECIPIENT}]", self.source())
  }

  /// The line for a message of type `T` above the maximum.
  pub(super) fn new_maximum<T>(&self, bytes: usize) -> String {
    let class = type_name::<T>();
    let source = self.source();
    format!("info {source}: New maximum payload size for [{class}] is [{bytes}] bytes. Sent to Actor[{RECIPIENT}].")
  }

  fn source(&self) -> String {
    let path = self.system.guardian().path();
    format!("LoggingRemoteInstrument({}://{})", path.root().address().protocol(), self.system.name())
  }
}
