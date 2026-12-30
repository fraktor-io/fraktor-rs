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
//! Parts of `TcpConnectionSpec`, whose other cases need a half-closed connection or real sockets.

mod support {
  mod tcp_failure;
  mod tcp_net;
  mod tcp_setup;
  mod tcp_sides;
  mod tcp_talk;
  pub(super) use tcp_failure::expect_failure;
  pub(super) use tcp_net::TcpNet;
  pub(super) use tcp_setup::{address, bind, expect_connected, wait, TcpSetup};
  pub(super) use tcp_talk::{expect_ack, expect_bytes, expect_end, expect_termination, is_reset, write, Ack};
}

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  io::tcp::protocol::{Bind, CloseCommand, Connect, ConnectionClosed, Register, TcpCommand, TcpEvent},
  io::tcp::TcpSettings,
  message::Message,
};
use fraktor_actor_port::io::errors::{IoError, IoErrorKind};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use support::{
  address, bind, expect_ack, expect_bytes, expect_connected, expect_end, expect_failure, expect_termination, is_reset,
  wait, write, Ack, TcpNet, TcpSetup,
};

fn all_closed(net: &TcpNet) -> bool {
  net.state().sockets.iter().all(|socket| socket.is_closed)
}

fn started(name: &str, settings: TcpSettings) -> TcpSetup {
  let mut setup = TcpSetup::new(name, settings);
  setup.bind_server();
  setup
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
