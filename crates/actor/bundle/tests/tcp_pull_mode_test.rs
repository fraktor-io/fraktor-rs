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

//! TCP in pull mode, in an actor system with threads and on a network in memory.
//!
//! `TcpListenerSpec` and `tcp_pull_mode_contract` have the listener and the accepted connections. Here are the
//! connections that go out, the ones that close, and a listener that ends with its handler.

mod support {
  mod tcp_net;
  mod tcp_setup;
  mod tcp_talk;
  use tcp_net::TcpNet;
  pub(super) use tcp_setup::{address, bind, expect_connected, wait, TcpSetup};
  pub(super) use tcp_talk::{expect_ack, expect_bytes, expect_end, expect_termination, is_reset, write, Ack};
}

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  io::tcp::protocol::{Bind, CloseCommand, Connect, ConnectionClosed, Register, TcpCommand},
  io::tcp::TcpSettings,
};
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use support::{
  address, bind, expect_ack, expect_bytes, expect_connected, expect_end, expect_termination, is_reset, wait, write,
  Ack, TcpSetup,
};

/// How long nothing may happen.
fn quiet() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(100))
}

/// A connection in pull mode whose peer is the test, with a buffer of two bytes.
struct Outgoing {
  setup: TcpSetup,
  client: ActorRef,
  handler: TestProbe,
  /// The endpoint of the client.
  endpoint: usize,
}

impl Outgoing {
  fn new(name: &str) -> Self {
    let settings = TcpSettings::new().with_direct_buffer_size(2).expect("a small buffer");
    let mut setup = TcpSetup::new(name, settings);
    setup.bind_server();
    let mut handler = setup.probe();
    handler.send(&setup.io, TcpCommand::Connect(Connect::new(setup.endpoint).with_pull_mode(true)));
    let (_, _, client) = expect_connected(&mut handler);
    handler.send(&client, TcpCommand::Register(Register::new(handler.ref_handle())));
    let endpoint = setup.net.state().sockets[1].endpoint.expect("the client connects");
    Self { setup, client, handler, endpoint }
  }

  fn peer_sends(&self, bytes: &[u8]) {
    self.setup.net.state().endpoints[self.endpoint].incoming.extend(bytes);
    self.setup.net.find_ready(self.endpoint);
  }

  fn is_reading(&self) -> bool {
    self.setup.net.state().sockets[1].read.is_some()
  }
}

// Mirrors `TcpConnection.doRead` (`TcpConnection.scala:263-307`) for the connections of `Connect`.
#[test]
fn an_outgoing_connection_reads_one_part_for_each_request() {
  let mut outgoing = Outgoing::new("TcpPullConnect");
  outgoing.peer_sends(b"abc");
  outgoing.handler.expect_no_message(quiet());

  for part in [&b"ab"[..], b"c"] {
    outgoing.handler.send(&outgoing.client, TcpCommand::ResumeReading);
    assert_eq!(expect_bytes(&mut outgoing.handler, part.len()), part);
    outgoing.handler.expect_no_message(quiet());
    assert!(!outgoing.is_reading(), "nobody asked for more");
  }

  outgoing.handler.send(&outgoing.client, TcpCommand::ResumeReading);
  let net = outgoing.setup.net.clone();
  outgoing.handler.await_cond(|| net.state().sockets[1].read.is_some(), wait());
  outgoing.peer_sends(b"d");
  assert_eq!(expect_bytes(&mut outgoing.handler, 1), b"d");
  outgoing.setup.spec.terminate();
}

// Mirrors `TcpConnection.closingWithPendingWrite` (`TcpConnection.scala:126-148`).
#[test]
fn a_connection_that_closes_reads_on_request_until_its_write_is_done() {
  let mut outgoing = Outgoing::new("TcpPullDrain");
  let net = outgoing.setup.net.clone();
  net.state().endpoints[outgoing.endpoint].room = Some(1);
  outgoing.peer_sends(b"abc");
  outgoing.handler.send(&outgoing.client, write(b"last", Ack(1)));
  outgoing.handler.send(&outgoing.client, CloseCommand::Close);
  outgoing.handler.expect_no_message(quiet());

  outgoing.handler.send(&outgoing.client, TcpCommand::ResumeReading);
  assert_eq!(expect_bytes(&mut outgoing.handler, 2), b"ab");
  outgoing.handler.send(&outgoing.client, TcpCommand::SuspendReading);
  outgoing.handler.expect_no_message(quiet());

  net.state().endpoints[outgoing.endpoint].room = None;
  net.find_ready(outgoing.endpoint);
  expect_ack(&mut outgoing.handler, Ack(1));
  assert_eq!(expect_end(&mut outgoing.handler), ConnectionClosed::Closed);
  outgoing.setup.spec.terminate();
}

// Mirrors `TcpConnection.unregistering` (`TcpConnection.scala:210-216`).
#[test]
fn a_connection_whose_socket_closes_neither_reads_nor_suspends() {
  let mut outgoing = Outgoing::new("TcpPullClosing");
  let net = outgoing.setup.net.clone();
  let key = net.state().sockets[1].key;
  outgoing.peer_sends(b"ab");
  net.state().is_running = false;
  outgoing.handler.send(&outgoing.client, CloseCommand::Close);
  outgoing.handler.await_cond(|| net.state().sockets[1].closing.is_some(), wait());

  for command in [TcpCommand::ResumeReading, TcpCommand::SuspendReading] {
    outgoing.handler.send(&outgoing.client, command);
  }
  outgoing.handler.expect_no_message(quiet());

  net.close(key);
  assert_eq!(expect_end(&mut outgoing.handler), ConnectionClosed::Closed);
  outgoing.handler.expect_no_message(quiet());
  outgoing.setup.spec.terminate();
}

// Mirrors the death pact of `TcpListener` (`TcpListener.scala:59`) and its `postStop`
// (`TcpListener.scala:154-163`).
#[test]
fn a_listener_that_ends_with_its_handler_leaves_nobody_waiting() {
  let mut setup = TcpSetup::new("TcpPullPact", TcpSettings::new());
  let handler = setup.probe();
  let mut commander = setup.probe();
  let command = Bind::new(handler.ref_handle(), address(4712)).with_pull_mode(true);
  let listener = bind(&setup.io, &mut commander, command);
  commander.send(&setup.io, TcpCommand::Connect(Connect::new(address(4712))));
  let (_, _, client) = expect_connected(&mut commander);
  commander.send(&client, TcpCommand::Register(Register::new(commander.ref_handle())));

  setup.spec.system_mut().stop(&handler.ref_handle());

  expect_termination(&mut setup, &[&listener]);
  let end = expect_end(&mut commander);
  assert!(end == ConnectionClosed::PeerClosed || is_reset(&end), "{end:?} does not come from the peer");
  setup.spec.terminate();
}
