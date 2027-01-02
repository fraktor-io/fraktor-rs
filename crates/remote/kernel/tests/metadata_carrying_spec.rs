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

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/MetadataCarryingSpec.scala`
//! (Pekko v2.0.0, 1 case, #446).

extern crate fraktor_remote_testkit;

mod support {
  mod artery_nodes;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod stage_pipe;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod test_host;

  pub(super) use artery_nodes::{ArteryNode, ArteryNodes};
}

use std::{
  mem,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_selection::ActorSelectionMessage, setup::ActorSystemSetup, supervision::ActorError,
    Actor, ActorContext, Props,
  },
  bytes::byte_string::ByteString,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, Serializer, SerializerId,
  },
};
use fraktor_remote_domain::instrument_metadata::InstrumentId;
use fraktor_remote_kernel::kernel::instrument::{
  InstrumentError, InstrumentedMessage, RemoteInstrument, RemoteInstruments, RemoteMessage,
};
use fraktor_remote_port::RemoteClockPort;
use support::{ArteryNode, ArteryNodes};

const METADATA: &str = "!!!";

/// `MetadataCarryingSpec.scala:103`.
#[derive(Debug, PartialEq, Eq)]
struct Ping(ByteString);

/// Writes a [`Ping`], as the Java serializer of the Pekko tests does.
struct PingSerializer;

impl PingSerializer {
  fn setup() -> ActorSystemSetup {
    let setup = SerializationSetup::new(|cx| {
      let types = vec![cx.types().register::<Ping>("org.apache.pekko.remote.artery.MetadataCarryingSpec$Ping")];
      vec![SerializerDetails::new("ping", Arc::new(Self), types)]
    });
    ActorSystemSetup::empty().with_setup(setup)
  }
}

impl Serializer for PingSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(446)
  }

  fn class_name(&self) -> &str {
    "PingSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(message.downcast_ref::<Ping>().expect("the type of the binding").0.to_vec())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(Ping(ByteString::from_array(bytes, 0, bytes.len()))))
  }
}

/// What a system tells its probe (`MetadataCarryingSpy`).
#[derive(Debug, PartialEq, Eq)]
enum Spied {
  WriteMetadata,
  MessageSent { size: usize, time: Duration },
  ReadMetadata(String),
  MessageReceived { size: usize, time: Duration },
}

/// The calls for the instruments of a system, each with the recipient and the sender of its message.
type Probe = Arc<Mutex<Vec<(Spied, String, String)>>>;

/// `MetadataCarryingSpec.scala:46-100`.
struct TestInstrument(Probe);

impl TestInstrument {
  /// Tells the probe about a [`Ping`], also inside a selection. Any other message is none of its business.
  fn spy(&self, message: &InstrumentedMessage<'_, Message>, spied: impl FnOnce() -> Spied) {
    let RemoteMessage::User(user) = message.message else { return };
    let selected = user.downcast_ref::<ActorSelectionMessage>().map(ActorSelectionMessage::message);
    if selected.unwrap_or(user).is::<Ping>() {
      let path = |path: Option<&str>| path.expect("a path").to_owned();
      self.0.lock().expect("probe").push((spied(), path(message.recipient), path(message.sender)));
    }
  }
}

impl RemoteInstrument<Message> for TestInstrument {
  fn identifier(&self) -> InstrumentId {
    InstrumentId::new(1).expect("an identifier")
  }

  fn serialization_timing_enabled(&self) -> bool {
    true
  }

  fn write_metadata(
    &mut self,
    message: &InstrumentedMessage<'_, Message>,
    write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    self.spy(message, || {
      write(&u32::try_from(METADATA.len()).expect("a short text").to_le_bytes());
      write(METADATA.as_bytes());
      Spied::WriteMetadata
    });
    Ok(())
  }

  fn message_sent(
    &mut self,
    message: &InstrumentedMessage<'_, Message>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError> {
    self.spy(message, || Spied::MessageSent { size, time });
    Ok(())
  }

  fn read_metadata(&mut self, message: &InstrumentedMessage<'_, Message>, frame: &[u8]) -> Result<(), InstrumentError> {
    self.spy(message, || {
      let (size, rest) = frame.split_first_chunk().expect("the length of the text");
      let text = &rest[..u32::from_le_bytes(*size) as usize];
      Spied::ReadMetadata(String::from_utf8(text.to_vec()).expect("a text"))
    });
    Ok(())
  }

  fn message_received(
    &mut self,
    message: &InstrumentedMessage<'_, Message>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError> {
    self.spy(message, || Spied::MessageReceived { size, time });
    Ok(())
  }
}

/// A clock that goes on by a nanosecond whenever somebody reads it.
struct SteppingClock(AtomicU64);

impl RemoteClockPort for SteppingClock {
  fn now_nanos(&self) -> u64 {
    self.0.fetch_add(1, Ordering::Relaxed)
  }
}

/// `MetadataCarryingSpec.scala:105-111`.
struct ProxyActor {
  local: ActorRef,
  remote: String,
}

impl Actor for ProxyActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if context.sender() == self.local {
      context.actor_selection_from_string(&self.remote).tell(message, context.self_ref());
    } else {
      self.local.tell(message, context.self_ref());
    }
    Ok(())
  }
}

fn start(name: &str, port: u16) -> (ArteryNode, Probe) {
  let probe = Probe::default();
  let spied = Arc::clone(&probe);
  let node = ArteryNode::start(name, port, PingSerializer::setup(), move || {
    let instrument = Box::new(TestInstrument(Arc::clone(&spied)));
    RemoteInstruments::new(vec![instrument], SteppingClock(AtomicU64::new(0)), |missed| panic!("{missed}"))
  });
  (node, probe)
}

/// What one message leads to on its way, and the size of its envelope (`MetadataCarryingSpec.scala:141-150`).
fn expect_carried(sender: &[(Spied, String, String)], receiver: &[(Spied, String, String)]) -> usize {
  let [(Spied::WriteMetadata, ..), (Spied::MessageSent { size, time }, ..)] = sender else {
    panic!("the sender has written metadata and sent a message: {sender:?}");
  };
  let [(Spied::ReadMetadata(metadata), ..), (Spied::MessageReceived { size: received, time: taken }, ..)] = receiver
  else {
    panic!("the receiver has read metadata and received a message: {receiver:?}");
  };
  assert_eq!(metadata, METADATA);
  assert!(*size > 0);
  assert!(*time > Duration::ZERO, "the time of the serialization");
  assert_eq!(received, size);
  assert!(*taken > Duration::ZERO, "the time of the deserialization");
  *size
}

/// Every call for a message gets the references of its envelope.
fn expect_references(calls: &[(Spied, String, String)], recipient: &str, sender: &str) {
  for (spied, to, from) in calls {
    assert!(to.starts_with(recipient), "{spied:?} to {to} instead of {recipient}");
    assert!(from.starts_with(sender), "{spied:?} from {from} instead of {sender}");
  }
}

/// `MetadataCarryingSpec.scala:127-161`.
#[test]
fn be_included_in_remote_messages() {
  let (mut system_a, probe_a) = start("local", 25520);
  let (mut system_b, probe_b) = start("systemB", 25521);
  system_b.start_echo("reply");
  let remote = system_b.user_path("reply");
  let (test_actor, got) = system_a.test_actor();
  let local = test_actor.clone();
  let proxy = Props::new(move || ProxyActor { local: local.clone(), remote: remote.clone() });
  let proxy = system_a.system.actor_of_named(proxy, "proxy").expect("a free name");
  let proxy_path = system_a.user_path("proxy");

  let mut nodes = ArteryNodes::connect(system_a, system_b);
  proxy.tell(Ping(ByteString::empty()), test_actor);
  nodes.settle();

  let got = mem::take(&mut *got.lock().expect("messages"));
  let pings: Vec<_> = got.iter().map(|message| message.downcast_ref::<Ping>()).collect();
  assert_eq!(pings, [Some(&Ping(ByteString::empty()))], "the answer");
  let (calls_a, calls_b) =
    (mem::take(&mut *probe_a.lock().expect("probe")), mem::take(&mut *probe_b.lock().expect("probe")));
  assert_eq!((calls_a.len(), calls_b.len()), (4, 4), "{calls_a:?}, {calls_b:?}");
  let (sent_a, read_a) = calls_a.split_at(2);
  let (read_b, sent_b) = calls_b.split_at(2);

  // The ping goes to the root of the other system, which looks the selected actor up.
  let ping = expect_carried(sent_a, read_b);
  for calls in [sent_a, read_b] {
    expect_references(calls, "fraktor://systemB@localhost:25521/", &proxy_path);
  }
  // The reply goes to the proxy itself.
  let reply = expect_carried(sent_b, read_a);
  for calls in [sent_b, read_a] {
    expect_references(calls, &proxy_path, "fraktor://systemB@localhost:25521/user/reply");
  }
  assert_ne!(ping, reply, "a selection has another size than the message that it holds");
  assert_eq!(nodes.take_errors(), [vec![], vec![]]);
}
