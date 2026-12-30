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

//! Port of `TcpIntegrationSpec`, on a network in memory.

mod support {
  mod tcp_net;
  mod tcp_setup;
  mod tcp_sides;
  mod tcp_talk;
  pub(super) use tcp_net::TcpNet;
  pub(super) use tcp_setup::{address, expect_connected, wait, TcpSetup};
  pub(super) use tcp_sides::Side;
  pub(super) use tcp_talk::{expect_ack, expect_bytes, expect_end, expect_termination, is_reset, write, Ack};
}

use std::net::Ipv4Addr;
use std::num::NonZeroU32;
use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, PoisonPill},
  bytes::byte_string::ByteString,
  io::tcp::protocol::{CloseCommand, Connect, ConnectionClosed, TcpCommand, TcpEvent, Write, WriteCommand},
  io::tcp::TcpSettings,
  message::Message,
};
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::options::{InetSocketOption, SocketBufferSize};
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use support::{
  address, expect_ack, expect_bytes, expect_connected, expect_end, expect_termination, is_reset, wait, write, Ack,
  Side, TcpNet, TcpSetup,
};

fn settings() -> TcpSettings {
  TcpSettings::new().with_trace_logging(true)
}

fn started(name: &str) -> TcpSetup {
  let mut setup = TcpSetup::new(name, settings());
  setup.bind_server();
  setup
}

fn all_closed(net: &TcpNet) -> bool {
  net.state().sockets.iter().all(|socket| socket.is_closed)
}

/// The bytes of the next `Received`.
fn expect_received(probe: &mut TestProbe) -> Vec<u8> {
  match probe.expect_msg_type_within::<TcpEvent>(wait()) {
    | TcpEvent::Received(bytes) => bytes.to_vec(),
    | other => panic!("{other:?} has no bytes"),
  }
}

/// Mirrors `chitchat`.
fn chat((client, client_handler): &mut Side, (server, server_handler): &mut Side) {
  let send = |handler: &TestProbe, connection: &ActorRef| {
    handler.send(connection, TcpCommand::Write(WriteCommand::from(Write::new(ByteString::from_array(&[0], 0, 1)))));
  };
  for _ in 0..100 {
    send(client_handler, client);
    assert_eq!(expect_received(server_handler), [0]);
    send(server_handler, server);
    assert_eq!(expect_received(client_handler), [0]);
  }
}

fn aborts(setup: &mut TcpSetup, mut near: Side, mut far: Side) {
  near.1.send(&near.0, CloseCommand::Abort);
  assert_eq!(expect_end(&mut near.1), ConnectionClosed::Aborted);
  assert!(is_reset(&expect_end(&mut far.1)));
  expect_termination(setup, &[&near.0, &far.0]);
}

fn is_poisoned(setup: &mut TcpSetup, near: Side, mut far: Side) {
  near.1.send(&near.0, PoisonPill);
  expect_termination(setup, &[&near.0]);
  assert!(is_reset(&expect_end(&mut far.1)));
  expect_termination(setup, &[&far.0]);
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly bind a test server"
#[test]
fn binds_a_test_server() {
  let mut setup = started("TcpBind");
  let state = setup.net.state();
  assert!(matches!(&state.sockets[..], [socket] if socket.local == setup.endpoint && !socket.is_closed));
  drop(state);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should allow connecting to and disconnecting from the test server"
#[test]
fn connects_to_and_disconnects_from_the_test_server() {
  let mut setup = started("TcpDisconnect");
  let (mut client, mut server) = setup.establish();
  client.1.send(&client.0, CloseCommand::Close);
  assert_eq!(expect_end(&mut client.1), ConnectionClosed::Closed);
  assert_eq!(expect_end(&mut server.1), ConnectionClosed::PeerClosed);
  expect_termination(&mut setup, &[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort from client side"
#[test]
fn an_abort_from_the_client_side_resets_the_connection() {
  let mut setup = started("TcpAbortClient");
  let (client, server) = setup.establish();
  aborts(&mut setup, client, server);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort from client side after chit-chat"
#[test]
fn an_abort_from_the_client_side_after_chit_chat_resets_the_connection() {
  let mut setup = started("TcpAbortClientChat");
  let (mut client, mut server) = setup.establish();
  chat(&mut client, &mut server);
  aborts(&mut setup, client, server);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort from server side"
#[test]
fn an_abort_from_the_server_side_resets_the_connection() {
  let mut setup = started("TcpAbortServer");
  let (client, server) = setup.establish();
  aborts(&mut setup, server, client);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort from server side after chit-chat"
#[test]
fn an_abort_from_the_server_side_after_chit_chat_resets_the_connection() {
  let mut setup = started("TcpAbortServerChat");
  let (mut client, mut server) = setup.establish();
  chat(&mut client, &mut server);
  aborts(&mut setup, server, client);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort via PoisonPill from client side"
#[test]
fn a_poison_pill_from_the_client_side_resets_the_connection() {
  let mut setup = started("TcpPoisonClient");
  let (client, server) = setup.establish();
  is_poisoned(&mut setup, client, server);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort via PoisonPill from client side after chit-chat"
#[test]
fn a_poison_pill_from_the_client_side_after_chit_chat_resets_the_connection() {
  let mut setup = started("TcpPoisonClientChat");
  let (mut client, mut server) = setup.establish();
  chat(&mut client, &mut server);
  is_poisoned(&mut setup, client, server);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort via PoisonPill from server side"
#[test]
fn a_poison_pill_from_the_server_side_resets_the_connection() {
  let mut setup = started("TcpPoisonServer");
  let (client, server) = setup.establish();
  is_poisoned(&mut setup, server, client);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly handle connection abort via PoisonPill from server side after chit-chat"
#[test]
fn a_poison_pill_from_the_server_side_after_chit_chat_resets_the_connection() {
  let mut setup = started("TcpPoisonServerChat");
  let (mut client, mut server) = setup.establish();
  chat(&mut client, &mut server);
  is_poisoned(&mut setup, server, client);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should properly complete one client/server request/response cycle"
#[test]
fn completes_a_request_and_its_response() {
  let mut setup = started("TcpCycle");
  let (mut client, mut server) = setup.establish();

  client.1.send(&client.0, write(b"Captain on the bridge!", Ack(1)));
  expect_ack(&mut client.1, Ack(1));
  assert_eq!(expect_received(&mut server.1), b"Captain on the bridge!");
  server.1.send(&server.0, write(b"For the king!", Ack(2)));
  expect_ack(&mut server.1, Ack(2));
  assert_eq!(expect_received(&mut client.1), b"For the king!");

  server.1.send(&server.0, CloseCommand::Close);
  assert_eq!(expect_end(&mut server.1), ConnectionClosed::Closed);
  assert_eq!(expect_end(&mut client.1), ConnectionClosed::PeerClosed);
  expect_termination(&mut setup, &[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should support waiting for writes with backpressure"
#[test]
fn waits_for_writes_with_backpressure() {
  let mut setup = TcpSetup::new("TcpBackpressure", settings());
  let size = SocketBufferSize::new(1024).expect("a positive size");
  setup.bind_options = [InetSocketOption::SendBufferSize(size)].into_iter().collect();
  setup.bind_server();
  let connect_options = [InetSocketOption::ReceiveBufferSize(size)].into_iter().collect();
  let (mut client, mut server) = setup.establish_with(connect_options);
  let bytes: Vec<u8> = (0..100_000_u32).map(|number| number.to_le_bytes()[0]).collect();

  server.1.send(&server.0, write(&bytes, Ack(7)));

  expect_ack(&mut server.1, Ack(7));
  assert_eq!(expect_bytes(&mut client.1, bytes.len()), bytes);
  server.1.send(&server.0, CloseCommand::Close);
  assert_eq!(expect_end(&mut server.1), ConnectionClosed::Closed, "the write is acknowledged once");
  assert_eq!(expect_end(&mut client.1), ConnectionClosed::PeerClosed);
  expect_termination(&mut setup, &[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should don't report Connected when endpoint isn't responding"
#[test]
fn does_not_report_a_connection_to_an_endpoint_that_does_not_respond() {
  let mut setup = TcpSetup::new("TcpSilent", settings());
  let mut commander = setup.probe();
  let endpoint = (Ipv4Addr::new(192, 0, 2, 1), 23825).into();
  setup.net.state().silent.insert(endpoint);

  commander.send(&setup.io, TcpCommand::Connect(Connect::new(endpoint)));

  commander.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  assert_eq!(setup.net.state().sockets.len(), 1, "the attempt has a socket");
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should reply with CommandFailed when a connect socket option fails before connect"
//
// The option is the host's to apply. It can fail while the host takes the request, or later.
#[test]
fn replies_with_a_failure_when_an_option_fails_before_the_connect() {
  let mut setup = TcpSetup::new("TcpOption", settings().with_max_channels(NonZeroU32::new(1)));
  let mut commander = setup.probe();
  let failure = IoError::new(IoErrorKind::Unsupported, IoPhase::Configure).with_description("boom");
  let net = setup.net.clone();

  for is_late in [false, true] {
    if is_late {
      net.state().failure = Some(failure.clone());
    } else {
      net.state().refusal = Some(failure.clone());
    }
    let command = Message::new(TcpCommand::Connect(Connect::new(address(1))));
    commander.send(&setup.io, command.clone());

    let answer = commander.receive_one(wait()).expect("a connect is answered");
    let Some(TcpEvent::CommandFailed(failed)) = answer.message().downcast_ref::<TcpEvent>() else {
      panic!("{:?} is no failure", answer.message());
    };
    assert!(failed.command().is_same_object(&command), "{failed} has another command");
    assert_eq!(failed.cause(), Some(&failure));
    commander.await_cond(|| all_closed(&net), wait());
    // The attempt has given its place back, which is the only one.
    expect_termination(&mut setup, &[answer.sender()]);
  }
  assert_eq!(net.state().sockets.len(), 2, "each attempt had a socket");
  setup.bind_server();
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should handle tcp connection actor death properly"
#[test]
fn a_connection_actor_that_dies_ends_the_connection() {
  let mut setup = TcpSetup::new("TcpDeath", settings());
  setup.net.state().outside.insert(setup.endpoint, Vec::new());
  let mut commander = setup.probe();
  commander.send(&setup.io, TcpCommand::Connect(Connect::new(setup.endpoint)));

  let (remote, _, connection) = expect_connected(&mut commander);
  assert_eq!(remote, setup.endpoint);
  let accepted = setup.net.state().outside[&setup.endpoint][0];
  commander.send(&connection, PoisonPill);

  let net = setup.net.clone();
  let has_ended = || {
    let state = net.state();
    state.endpoints[accepted].is_ended || state.endpoints[accepted].is_reset
  };
  commander.await_cond(has_ended, TestTimeFactor::from_env().dilated(Duration::from_secs(3)));
  expect_termination(&mut setup, &[&connection]);
  setup.spec.terminate();
}
