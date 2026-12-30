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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/io/UdpConnectedIntegrationSpec.scala
//
// The 6 cases under `"The UDP connection oriented implementation" must` are kept as one test each, with the
// original name as a comment. The actors run on the threads of a real actor system. The sockets are those of a
// network in memory, where a datagram to an address without a socket makes the next read of a connected socket
// find that nobody is there.
//
// The probe `test_actor` stands for the test actor of the original, which also is the implicit sender.

//! `IO(UdpConnected)` in an actor system with threads and on a network in memory.

mod support {
  mod udp_net;
  mod udp_setup;
  pub(super) use udp_net::{Arrival, Taking, UdpNet};
  pub(super) use udp_setup::{address, bytes, dns, expect_received, send, settings, unbind, wait, UdpSetup};
}

use std::net::SocketAddr;
use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  bytes::byte_string::ByteString,
  io::manager_ref,
  io::udp::protocol::UdpEndpoint,
  io::udp::UdpSettingsConfig,
  io::udp_connected::protocol::{Connect, Send, UdpConnectedCommand, UdpConnectedEvent},
  io::udp_connected::UdpConnectedExtensionId,
  message::Message,
};
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::requests::CloseMode;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use support::{address, bytes, dns, expect_received, send, settings, unbind, wait, Arrival, Taking, UdpNet, UdpSetup};

/// What a writer hears of its datagram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ack(u8);

/// Both extensions on one network.
struct Setup {
  udp: UdpSetup,
  io: ActorRef,
}

impl Setup {
  fn new(name: &str) -> Self {
    let mut udp = UdpSetup::new(name, settings(UdpSettingsConfig::default()));
    let transport = UdpNet { transport: 1, ..udp.net.clone() };
    let id = UdpConnectedExtensionId::new(settings(UdpSettingsConfig::default()), Box::new(transport));
    let id = id.with_dns(dns());
    let io = manager_ref(&id, udp.spec.system_mut()).expect("the extension starts");
    Self { udp, io }
  }

  /// Mirrors `connectUdp`.
  fn connect(&mut self, local: Option<SocketAddr>, remote: SocketAddr, handler: &TestProbe) -> ActorRef {
    let mut commander = self.udp.probe();
    let connect = Connect::new(handler.ref_handle(), remote);
    let connect = if let Some(local) = local { connect.with_local(local) } else { connect };
    commander.send(&self.io, UdpConnectedCommand::Connect(connect));
    let answer = commander.receive_one(wait()).expect("a connect is answered");
    let event = answer.message().downcast_ref::<UdpConnectedEvent>();
    assert!(matches!(event, Some(UdpConnectedEvent::Connected)), "{event:?}");
    answer.sender().clone()
  }

  fn end(mut self) {
    self.udp.spec.terminate();
  }
}

fn send_to_peer(payload: &ByteString) -> UdpConnectedCommand {
  UdpConnectedCommand::Send(Send::new(payload.clone()))
}

fn send_with_ack(payload: &ByteString, ack: u8) -> UdpConnectedCommand {
  UdpConnectedCommand::Send(Send::new(payload.clone()).with_ack(Message::new(Ack(ack))))
}

fn expect_from_peer(handler: &mut TestProbe, payload: &ByteString) {
  match handler.expect_msg_type_within::<UdpConnectedEvent>(wait()) {
    | UdpConnectedEvent::Received(data) => assert_eq!(data, *payload),
    | other => panic!("{other:?} is no datagram"),
  }
}

/// Expects the failure of a connect to `remote`.
fn expect_connect_failure(commander: &mut TestProbe, remote: &UdpEndpoint) {
  match commander.expect_msg_type_within::<UdpConnectedEvent>(wait()) {
    | UdpConnectedEvent::CommandFailed(failed) => {
      let command = failed.command().downcast_ref();
      assert!(matches!(command, Some(UdpConnectedCommand::Connect(connect)) if connect.remote() == remote));
    },
    | other => panic!("{other:?} is no failure"),
  }
}

/// Connects `times` times to a name that DNS does not know.
fn report_an_unknown_name(name: &str, times: usize) {
  let mut setup = Setup::new(name);
  let server_address = UdpEndpoint::named("doesnotexist.local", 1234);
  for _ in 0..times {
    let mut commander = setup.udp.probe();
    let handler = setup.udp.probe();
    let command = Connect::new(handler.ref_handle(), server_address.clone());
    commander.send(&setup.io, UdpConnectedCommand::Connect(command));
    expect_connect_failure(&mut commander, &server_address);
  }
  assert!(setup.udp.net.state().sockets.is_empty(), "no socket is opened for an unknown name");
  setup.end();
}

// "report error if can not resolve"
#[test]
fn report_error_if_can_not_resolve() {
  report_an_unknown_name("UdpConnectedUnknown", 1);
}

// "report error if can not resolve (cached)"
#[test]
fn report_error_if_can_not_resolve_cached() {
  report_an_unknown_name("UdpConnectedUnknownCached", 2);
}

/// Sends one datagram from `local` to `server_address` and one back.
fn send_and_receive(name: &str, server_address: SocketAddr, local: Option<SocketAddr>) {
  let mut setup = Setup::new(name);
  let mut test_actor = setup.udp.probe();
  let (_, server) = setup.udp.bind(server_address, &test_actor);
  let data1 = bytes("To infinity and beyond!");
  let data2 = bytes("All your datagram belong to us");
  let connection = setup.connect(local, server_address, &test_actor);
  test_actor.send(&connection, send_to_peer(&data1));

  let client_address = expect_received(&mut test_actor, &data1);
  assert!(local.is_none_or(|local| local == client_address), "{client_address}");

  test_actor.send(&server, send(&data2, client_address));
  expect_from_peer(&mut test_actor, &data2);
  setup.end();
}

// "be able to send and receive without binding"
#[test]
fn be_able_to_send_and_receive_without_binding() {
  send_and_receive("UdpConnectedWithoutBinding", address(4711), None);
}

// "be able to send and receive with binding"
#[test]
fn be_able_to_send_and_receive_with_binding() {
  send_and_receive("UdpConnectedWithBinding", address(4711), Some(address(4712)));
}

// "be able to unbind and bind again successfully"
#[test]
fn be_able_to_unbind_and_bind_again_successfully() {
  let mut setup = Setup::new("UdpConnectedRebind");
  let mut test_actor = setup.udp.probe();
  let (server_address, client_address) = (address(4711), address(4712));
  let (_, server1) = setup.udp.bind(server_address, &test_actor);

  let data1 = bytes("test");
  let client = setup.connect(Some(client_address), server_address, &test_actor);
  test_actor.send(&client, send_to_peer(&data1));
  expect_received(&mut test_actor, &data1);

  unbind(&server1, &mut test_actor);

  // Reusing the address
  setup.udp.bind(server_address, &test_actor);
  test_actor.send(&client, send_to_peer(&data1));
  expect_received(&mut test_actor, &data1);
  setup.end();
}

// "be able to send and receive when server goes away (and comes back)"
//
// The original waits a second because a connection that stops needs time for it. Here the network says that the
// connection has read that nobody is there, and the watch says that it lives on.
#[test]
fn be_able_to_send_and_receive_when_server_goes_away_and_comes_back() {
  let mut setup = Setup::new("UdpConnectedServerGoesAway");
  let mut test_actor = setup.udp.probe();
  let (server_address, client_address) = (address(4711), address(4712));
  let mut server_handler = setup.udp.probe();
  let (_, server) = setup.udp.bind(server_address, &server_handler);

  let client_handler = setup.udp.probe();
  let client_commander = setup.connect(Some(client_address), server_address, &client_handler);
  let mut watcher = setup.udp.probe();
  watcher.watch(&client_commander);

  let data1 = bytes("To infinity and beyond!");
  test_actor.send(&client_commander, send_to_peer(&data1));
  assert_eq!(expect_received(&mut server_handler, &data1), client_address);

  unbind(&server, &mut test_actor);

  let net = setup.udp.net.clone();
  for ack in [1, 2] {
    test_actor.send(&client_commander, send_with_ack(&bytes("data to trigger fail"), ack));
    assert_eq!(test_actor.expect_msg_type_within::<Ack>(wait()), Ack(ack));
    let has_read = || {
      let state = net.state();
      state.sockets[1].inbox.is_empty() && state.sockets[1].read.is_some()
    };
    test_actor.await_cond(has_read, wait());
  }

  // when a new server appears at the same port it should be able to receive
  let mut server_incarnation2_handler = setup.udp.probe();
  let (_, server_incarnation2) = setup.udp.bind(server_address, &server_incarnation2_handler);
  let data_to_new_incarnation = bytes("Data to new incarnation");
  test_actor.send(&client_commander, send_with_ack(&data_to_new_incarnation, 3));
  assert_eq!(test_actor.expect_msg_type_within::<Ack>(wait()), Ack(3));
  assert_eq!(expect_received(&mut server_incarnation2_handler, &data_to_new_incarnation), client_address);
  watcher.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));

  unbind(&server_incarnation2, &mut test_actor);
  setup.end();
}

// The cases below are not in the original.

/// A connection that the host refuses tells its commander.
#[test]
fn a_connect_that_the_host_refuses_fails() {
  let mut setup = Setup::new("UdpConnectedRefused");
  let (mut commander, handler) = (setup.udp.probe(), setup.udp.probe());
  setup.udp.net.state().refusal = Some(IoError::new(IoErrorKind::Other, IoPhase::Connect));
  let connect = Connect::new(handler.ref_handle(), address(4711));
  commander.send(&setup.io, UdpConnectedCommand::Connect(connect));
  expect_connect_failure(&mut commander, &address(4711).into());
  setup.end();
}

/// An option that fails after the registration stops the connection, and the commander hears nothing.
///
/// `afterConnect` runs outside `reportConnectFailure` (`UdpConnection.scala:89-94`).
#[test]
fn an_option_that_fails_after_the_registration_ends_the_connection_silently() {
  let mut setup = Setup::new("UdpConnectedLateOption");
  let (mut commander, handler) = (setup.udp.probe(), setup.udp.probe());
  setup.udp.net.state().failure = Some(IoError::new(IoErrorKind::Unsupported, IoPhase::Configure));
  let connect = Connect::new(handler.ref_handle(), address(4711));
  commander.send(&setup.io, UdpConnectedCommand::Connect(connect));
  let net = setup.udp.net.clone();
  commander.await_cond(|| net.state().sockets.first().is_some_and(|socket| socket.is_closed), wait());
  commander.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
  setup.end();
}

/// A disconnect closes the socket, and frees its address before replying.
#[test]
fn a_disconnected_socket_frees_its_address() {
  let mut setup = Setup::new("UdpConnectedDisconnect");
  let (mut commander, handler) = (setup.udp.probe(), setup.udp.probe());
  let connection = setup.connect(Some(address(4712)), address(4711), &handler);
  commander.send(&connection, UdpConnectedCommand::Disconnect);
  let answer = commander.expect_msg_type_within::<UdpConnectedEvent>(wait());
  assert!(matches!(answer, UdpConnectedEvent::Disconnected), "{answer:?}");
  assert!(setup.udp.net.state().sockets[0].is_closed, "the socket is closed before Disconnected arrives");
  setup.connect(Some(address(4712)), address(4711), &handler);
  setup.end();
}

/// A disconnect waits until the host confirms closure before replying `Disconnected`, allowing immediate
/// local endpoint reuse and ignoring duplicate `Disconnect` commands while closing.
#[test]
fn disconnect_waits_for_host_close_before_acknowledging_and_allows_immediate_reuse() {
  let mut setup = Setup::new("UdpConnectedDeferredClose");
  let (mut commander, mut duplicate, handler) = (setup.udp.probe(), setup.udp.probe(), setup.udp.probe());
  let connection = setup.connect(Some(address(4712)), address(4711), &handler);

  // Switch the test network to manual completion so `IoEvent::Closed` is deferred.
  let net = setup.udp.net.clone();
  net.state().is_running = false;
  commander.send(&connection, UdpConnectedCommand::Disconnect);
  commander.await_cond(|| net.state().sockets[0].closing.is_some(), wait());
  assert_eq!(net.state().sockets[0].closing, Some(CloseMode::Graceful));
  assert!(!net.state().sockets[0].is_closed);

  // Duplicate Disconnect while already closing must neither reply early nor overwrite the requester.
  duplicate.send(&connection, UdpConnectedCommand::Disconnect);
  let quiet = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  commander.expect_no_message(quiet);
  duplicate.expect_no_message(quiet);
  assert!(!net.state().sockets[0].is_closed);

  // Completing closure at the host delivers Disconnected and immediately frees the local endpoint.
  let key = net.state().sockets[0].key;
  net.state().is_running = true;
  net.close(key);
  let answer = commander.expect_msg_type_within::<UdpConnectedEvent>(wait());
  assert!(matches!(answer, UdpConnectedEvent::Disconnected), "{answer:?}");
  assert!(net.state().sockets[0].is_closed);
  duplicate.expect_no_message(quiet);

  setup.connect(Some(address(4712)), address(4711), &handler);
  setup.end();
}

/// A socket that breaks ends its connection, whether it reads or sends. The writer hears nothing.
#[test]
fn a_connection_ends_with_its_socket() {
  let mut setup = Setup::new("UdpConnectedBroken");
  let (mut commander, handler) = (setup.udp.probe(), setup.udp.probe());
  let net = setup.udp.net.clone();
  for (index, is_reading) in [true, false].into_iter().enumerate() {
    let connection = setup.connect(None, address(4711), &handler);
    commander.watch(&connection);
    let key = net.state().sockets[index].key;
    if is_reading {
      net.state().sockets[index].inbox.push_back(Arrival::Breaks);
      net.find_ready(key);
    } else {
      net.state().sockets[index].taking = Taking::Breaks;
      commander.send(&connection, send_to_peer(&bytes("data")));
    }
    commander.expect_terminated(&connection, wait());
  }
  setup.end();
}
