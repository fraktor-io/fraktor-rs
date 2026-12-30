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

//! What the two sides of a TCP connection send, and what they hear.

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  bytes::byte_string::ByteString,
  io::tcp::protocol::{ConnectionClosed, TcpCommand, TcpEvent, Write, WriteAck, WriteCommand},
  message::Message,
};
use fraktor_actor_port::io::errors::IoErrorKind;
use fraktor_testkit::test_kit::TestProbe;

use super::{wait, TcpSetup};

/// What a writer hears of its write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ack(pub u8);

pub fn write(bytes: &[u8], ack: Ack) -> TcpCommand {
  let write = Write::new(ByteString::from_array(bytes, 0, bytes.len())).with_ack(WriteAck::Ack(Message::new(ack)));
  TcpCommand::Write(WriteCommand::from(write))
}

pub fn expect_ack(probe: &mut TestProbe, ack: Ack) {
  assert_eq!(probe.expect_msg_type_within::<Ack>(wait()), ack);
}

/// Collects `length` bytes, however the connection splits them.
pub fn expect_bytes(probe: &mut TestProbe, length: usize) -> Vec<u8> {
  let mut bytes = Vec::new();
  while bytes.len() < length {
    match probe.expect_msg_type_within::<TcpEvent>(wait()) {
      | TcpEvent::Received(part) => bytes.extend(part.to_vec()),
      | other => panic!("{other:?} has no bytes"),
    }
  }
  bytes
}

pub fn expect_end(probe: &mut TestProbe) -> ConnectionClosed {
  probe.expect_msg_type_within::<ConnectionClosed>(wait())
}

pub fn is_reset(event: &ConnectionClosed) -> bool {
  event.error_cause().is_some_and(|cause| cause.kind() == IoErrorKind::ConnectionReset)
}

pub fn expect_termination(setup: &mut TcpSetup, actors: &[&ActorRef]) {
  let mut watcher = setup.probe();
  for actor in actors {
    watcher.watch(actor);
    watcher.expect_terminated(actor, wait());
  }
}
