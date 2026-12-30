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

//! TCP connections in push mode, in an actor system with threads and on a network in memory.
//!
//! Parts of `TcpListenerSpec`, `TcpConnectionSpec` and `TcpIntegrationSpec`, whose other cases need pull
//! mode, a half-closed connection or real sockets.

mod support {
  mod tcp_net;
  mod tcp_setup;
  pub(super) use tcp_net::TcpNet;
  pub(super) use tcp_setup::{address, bind, expect_connected, expect_failure, wait, Side, TcpSetup};
}

use std::num::NonZeroU32;
use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, PoisonPill},
  bytes::byte_string::ByteString,
  io::tcp::protocol::{
    Bind, CloseCommand, Connect, ConnectionClosed, Register, TcpCommand, TcpEvent, Write, WriteAck, WriteCommand,
  },
  io::tcp::TcpSettings,
  message::Message,
};
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use support::{address, bind, expect_connected, expect_failure, wait, Side, TcpNet, TcpSetup};

/// What a writer hears of its write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ack(u8);

fn write(bytes: &[u8], ack: Ack) -> TcpCommand {
  let write = Write::new(ByteString::from_array(bytes, 0, bytes.len())).with_ack(WriteAck::Ack(Message::new(ack)));
  TcpCommand::Write(WriteCommand::from(write))
}

fn expect_ack(probe: &mut TestProbe, ack: Ack) {
  assert_eq!(probe.expect_msg_type_within::<Ack>(wait()), ack);
}

/// Collects `length` bytes, however the connection splits them.
fn expect_bytes(probe: &mut TestProbe, length: usize) -> Vec<u8> {
  let mut bytes = Vec::new();
  while bytes.len() < length {
    match probe.expect_msg_type_within::<TcpEvent>(wait()) {
      | TcpEvent::Received(part) => bytes.extend(part.to_vec()),
      | other => panic!("{other:?} has no bytes"),
    }
  }
  bytes
}

fn expect_end(probe: &mut TestProbe) -> ConnectionClosed {
  probe.expect_msg_type_within::<ConnectionClosed>(wait())
}

fn is_reset(event: &ConnectionClosed) -> bool {
  event.error_cause().is_some_and(|cause| cause.kind() == IoErrorKind::ConnectionReset)
}

fn expect_termination(setup: &mut TcpSetup, actors: &[&ActorRef]) {
  let mut watcher = setup.probe();
  for actor in actors {
    watcher.watch(actor);
    watcher.expect_terminated(actor, wait());
  }
}

/// Each side writes, and the other one receives it. Mirrors `chitchat`.
fn chat((client, client_handler): &mut Side, (server, server_handler): &mut Side) {
  client_handler.send(client, write(b"Captain on the bridge!", Ack(1)));
  expect_ack(client_handler, Ack(1));
  assert_eq!(expect_bytes(server_handler, 22), b"Captain on the bridge!");
  server_handler.send(server, write(b"For the king!", Ack(2)));
  expect_ack(server_handler, Ack(2));
  assert_eq!(expect_bytes(client_handler, 13), b"For the king!");
}

fn all_closed(net: &TcpNet) -> bool {
  net.state().sockets.iter().all(|socket| socket.is_closed)
}

fn started(name: &str, settings: TcpSettings) -> TcpSetup {
  let mut setup = TcpSetup::new(name, settings);
  setup.bind_server();
  setup
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "The TCP transport implementation should allow connecting to and disconnecting from the test server"
// - "... properly complete one client/server request/response cycle"
#[test]
fn each_side_gets_what_the_other_one_writes_and_hears_of_its_close() {
  let mut setup = started("TcpPushChat", TcpSettings::new());
  let (mut client, mut server) = setup.establish();
  chat(&mut client, &mut server);

  server.1.send(&server.0, CloseCommand::Close);

  assert_eq!(expect_end(&mut server.1), ConnectionClosed::Closed);
  assert_eq!(expect_end(&mut client.1), ConnectionClosed::PeerClosed);
  expect_termination(&mut setup, &[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "... properly handle connection abort from client side after chit-chat"
#[test]
fn an_abort_resets_the_other_side() {
  let mut setup = started("TcpPushAbort", TcpSettings::new());
  let (mut client, mut server) = setup.establish();
  chat(&mut client, &mut server);

  client.1.send(&client.0, CloseCommand::Abort);

  assert_eq!(expect_end(&mut client.1), ConnectionClosed::Aborted);
  assert!(is_reset(&expect_end(&mut server.1)));
  expect_termination(&mut setup, &[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "... properly handle connection abort via PoisonPill from server side"
#[test]
fn a_connection_that_is_stopped_resets_the_other_side() {
  let mut setup = started("TcpPushPoison", TcpSettings::new());
  let (mut client, server) = setup.establish();

  server.1.send(&server.0, PoisonPill);

  assert!(is_reset(&expect_end(&mut client.1)));
  expect_termination(&mut setup, &[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "... support waiting for writes with backpressure"
#[test]
fn a_long_write_is_acknowledged_once_and_arrives_whole() {
  let settings = TcpSettings::new().with_direct_buffer_size(1024).expect("a small buffer");
  let mut setup = started("TcpPushLongWrite", settings);
  let (mut client, mut server) = setup.establish();
  let bytes: Vec<u8> = (0..100_000_u32).map(|number| number.to_le_bytes()[0]).collect();

  server.1.send(&server.0, write(&bytes, Ack(7)));

  expect_ack(&mut server.1, Ack(7));
  assert_eq!(expect_bytes(&mut client.1, bytes.len()), bytes);
  server.1.send(&server.0, CloseCommand::Close);
  assert_eq!(expect_end(&mut server.1), ConnectionClosed::Closed, "nothing came between the answers");
  assert_eq!(expect_end(&mut client.1), ConnectionClosed::PeerClosed);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpIntegrationSpec.scala
// - "... reply with CommandFailed when a connect socket option fails before connect"
//
// The option is the host's to apply. It can fail while the host takes the request, or later.
#[test]
fn an_option_that_fails_before_the_connect_ends_the_attempt() {
  let mut setup = TcpSetup::new("TcpPushOption", TcpSettings::new().with_max_channels(NonZeroU32::new(1)));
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

#[test]
fn a_connect_that_nobody_accepts_names_the_cause() {
  let mut setup = TcpSetup::new("TcpPushRefused", TcpSettings::new());
  let mut commander = setup.probe();

  commander.send(&setup.io, TcpCommand::Connect(Connect::new(setup.endpoint)));

  let failed = expect_failure(&mut commander);
  assert_eq!(failed.cause().map(IoError::kind), Some(IoErrorKind::ConnectionRefused));
  assert!(all_closed(&setup.net));
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must accept acceptable connections and register them with its parent"
// - "... react to Unbind commands by replying with Unbound and stopping itself"
#[test]
fn a_listener_accepts_more_than_a_batch_and_ends_with_an_unbind() {
  let batch = NonZeroU32::new(2).expect("two");
  let mut setup = TcpSetup::new("TcpPushListener", TcpSettings::new().with_batch_accept_limit(batch));
  let listener = setup.bind_server();
  let net = setup.net.clone();
  let key = net.state().sockets[0].key;

  let mut accepted = Vec::new();
  for port in 1..=5 {
    let endpoint = net.state().wire();
    net.arrive(key, endpoint, address(port));
  }
  for _ in 1..=5 {
    let (remote, local, _) = expect_connected(&mut setup.bind_handler);
    assert_eq!(local, setup.endpoint);
    accepted.push(remote.port());
  }
  // The connections run at the same time, so their answers can overtake each other.
  accepted.sort_unstable();
  assert_eq!(accepted, [1, 2, 3, 4, 5]);

  let mut commander = setup.probe();
  commander.send(&listener, TcpCommand::Unbind);
  let answer = commander.receive_one(wait()).expect("an unbind is answered");
  assert!(matches!(answer.message().downcast_ref::<TcpEvent>(), Some(TcpEvent::Unbound)));
  assert_eq!(answer.sender(), &listener);
  assert!(net.state().sockets[0].is_closed, "the answer comes after the close");
  expect_termination(&mut setup, &[&listener]);
  setup.bind_server();
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "... drop an incoming connection if it cannot be registered with a selector"
#[test]
fn a_listener_closes_a_connection_that_finds_no_place() {
  let mut setup = started("TcpPushDrop", TcpSettings::new().with_max_channels(NonZeroU32::new(1)));
  let net = setup.net.clone();
  let key = net.state().sockets[0].key;
  let warning = EventFilter::warning().pattern(".*selector capacity limit.*").with_occurrences(1);

  let endpoint = setup.spec.intercept(&warning, |_| {
    let endpoint = net.state().wire();
    net.arrive(key, endpoint, address(1));
    endpoint
  });

  let mut probe = setup.probe();
  probe.await_cond(|| net.state().endpoints[endpoint ^ 1].is_ended, wait());
  assert!(!setup.bind_handler.msg_available(), "the handler hears nothing");
  setup.spec.terminate();
}

#[test]
fn a_bind_to_an_address_in_use_fails() {
  let mut setup = started("TcpPushBind", TcpSettings::new());
  let mut commander = setup.probe();
  let command = Message::new(TcpCommand::Bind(Bind::new(setup.bind_handler.ref_handle(), setup.endpoint)));

  commander.send(&setup.io, command.clone());

  let failed = expect_failure(&mut commander);
  assert!(failed.command().is_same_object(&command), "{failed} has another command");
  assert_eq!(failed.cause().map(IoError::kind), Some(IoErrorKind::AddressInUse));
  bind(&setup.io.clone(), &mut commander, Bind::new(setup.bind_handler.ref_handle(), address(4712)));
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala
// - "An outgoing connection must time out when Connected isn't answered with Register"
#[test]
fn a_connection_that_nobody_registers_for_ends() {
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  let mut setup = started("TcpPushRegister", TcpSettings::new().with_register_timeout(Some(timeout)));
  let mut commander = setup.probe();

  commander.send(&setup.io, TcpCommand::Connect(Connect::new(setup.endpoint)));

  let (_, _, client) = expect_connected(&mut commander);
  let (_, _, server) = expect_connected(&mut setup.bind_handler);
  expect_termination(&mut setup, &[&client, &server]);
  assert!(!commander.msg_available(), "the end is silent");
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala
// - "An outgoing connection must support ResumeWriting (backed up)"
#[test]
fn a_second_write_fails_with_its_own_command_until_the_writer_resumes() {
  let mut setup = started("TcpPushSuspend", TcpSettings::new());
  let (mut client, mut server) = setup.establish();
  let net = setup.net.clone();
  let endpoint = net.state().sockets[1].endpoint.expect("the client connects");
  net.state().endpoints[endpoint].room = Some(3);

  client.1.send(&client.0, write(b"first", Ack(1)));
  let second = Message::new(write(b"second", Ack(2)));
  client.1.send(&client.0, second.clone());
  let failed = expect_failure(&mut client.1);
  assert!(failed.command().is_same_object(&second), "{failed} has another command");
  assert_eq!(expect_bytes(&mut server.1, 3), b"fir");

  client.1.send(&client.0, TcpCommand::ResumeWriting);
  let resume = Message::new(TcpCommand::ResumeWriting);
  client.1.send(&client.0, resume.clone());
  let failed = expect_failure(&mut client.1);
  assert!(failed.command().is_same_object(&resume), "one writer waits already");

  net.state().endpoints[endpoint].room = None;
  net.find_ready(endpoint);
  expect_ack(&mut client.1, Ack(1));
  assert!(matches!(client.1.expect_msg_type_within::<TcpEvent>(wait()), TcpEvent::WritingResumed));
  assert_eq!(expect_bytes(&mut server.1, 2), b"st");
  client.1.send(&client.0, second);
  expect_ack(&mut client.1, Ack(2));
  assert_eq!(expect_bytes(&mut server.1, 6), b"second");
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala
// - "An outgoing connection must close the connection when connection handler dies while connected"
#[test]
fn a_connection_ends_with_its_handler() {
  let mut setup = started("TcpPushPact", TcpSettings::new());
  let (client, mut server) = setup.establish();

  setup.spec.system_mut().stop(&client.1.ref_handle());

  assert!(is_reset(&expect_end(&mut server.1)));
  expect_termination(&mut setup, &[&client.0, &server.0]);
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpConnectionSpec.scala
// - "An outgoing connection must receive data directly when the connection is established"
#[test]
fn bytes_that_came_before_the_registration_reach_the_handler() {
  let mut setup = started("TcpPushEarly", TcpSettings::new());
  let mut commander = setup.probe();
  commander.send(&setup.io, TcpCommand::Connect(Connect::new(setup.endpoint)));
  let (_, _, client) = expect_connected(&mut commander);
  let endpoint = setup.net.state().sockets[1].endpoint.expect("the client connects");
  setup.net.state().endpoints[endpoint].incoming.extend(b"early");

  let mut handler = setup.probe();
  commander.send(&client, TcpCommand::Register(Register::new(handler.ref_handle())));

  assert_eq!(expect_bytes(&mut handler, 5), b"early");
  setup.spec.terminate();
}

// Mirrors `TcpConnection.postStop` (`TcpConnection.scala:428-433`), whose notice waits for the close of the
// socket also when somebody stops the actor in between.
#[test]
fn a_connection_that_is_stopped_while_its_socket_closes_still_tells_the_end() {
  let mut setup = started("TcpPushStop", TcpSettings::new());
  let (mut client, _server) = setup.establish();
  let net = setup.net.clone();
  let key = net.state().sockets[1].key;
  net.state().is_running = false;

  client.1.send(&client.0, CloseCommand::Close);
  client.1.await_cond(|| net.state().sockets[1].closing.is_some(), wait());
  setup.spec.system_mut().stop(&client.0);
  expect_termination(&mut setup, &[&client.0]);
  assert!(!client.1.msg_available(), "the socket is still open");

  net.close(key);
  assert_eq!(expect_end(&mut client.1), ConnectionClosed::Closed);
  setup.spec.terminate();
}
