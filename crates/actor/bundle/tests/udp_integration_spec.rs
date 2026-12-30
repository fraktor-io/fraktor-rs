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
//   actor-tests/src/test/scala/org/apache/pekko/io/UdpIntegrationSpec.scala
//
// The 7 cases under `"The UDP Fire-and-Forget implementation" must` are kept as one test each, with the
// original name as a comment. The actors run on the threads of a real actor system. The sockets are those of a
// network in memory, which also gives every bind a free port.
//
// Three cases write a socket option of their own and count the calls of its hooks. Such an option belongs to the
// transport of a host (docs/pekko-differences/3745-io-user-defined-socket-option-hooks.yaml). The port of a case
// looks at what the transport is asked for, which is all that a hook depends on in the actors.

//! `IO(Udp)` in an actor system with threads and on a network in memory.

mod support {
  mod udp_net;
  mod udp_setup;
  pub(super) use udp_net::{Arrival, Taking, UdpNet};
  pub(super) use udp_setup::{address, bytes, expect_received, send, settings, unbind, wait, UdpSetup};
}

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  io::udp::protocol::{Bind, CommandFailed, Send, SendAck, SimpleSender, UdpCommand, UdpEndpoint, UdpEvent},
  io::udp::UdpSettingsConfig,
  message::Message,
};
use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  options::InetSocketOption,
  udp::{UdpOpenRequest, UdpSocketOption},
};
use fraktor_testkit::test_kit::TestProbe;

use support::{address, bytes, expect_received, send, settings, unbind, wait, Arrival, Taking, UdpSetup};

/// What a writer hears of its datagram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Ack(u8);

fn started(name: &str) -> UdpSetup {
  UdpSetup::new(name, settings(UdpSettingsConfig::default()))
}

/// Mirrors `createSimpleSender`.
fn create_simple_sender(setup: &mut UdpSetup) -> ActorRef {
  let mut commander = setup.probe();
  commander.send(&setup.io, UdpCommand::SimpleSender(SimpleSender::default()));
  let answer = commander.receive_one(wait()).expect("a simple sender is ready");
  let event = answer.message().downcast_ref::<UdpEvent>();
  assert!(matches!(event, Some(UdpEvent::SimpleSenderReady)), "{event:?}");
  answer.sender().clone()
}

/// The answer to a command that failed.
fn expect_failure(probe: &mut TestProbe) -> CommandFailed {
  match probe.expect_msg_type_within::<UdpEvent>(wait()) {
    | UdpEvent::CommandFailed(failed) => failed,
    | other => panic!("{other:?} is no failure"),
  }
}

/// The datagram that a failure is about.
fn failed_send(failed: &CommandFailed) -> &Send {
  match failed.command().downcast_ref::<UdpCommand>() {
    | Some(UdpCommand::Send(send)) => send,
    | other => panic!("{other:?} is no datagram"),
  }
}

// "be able to send without binding"
#[test]
fn be_able_to_send_without_binding() {
  let mut setup = started("UdpSendWithoutBinding");
  let mut test_actor = setup.probe();
  let (server_address, _) = setup.bind(address(0), &test_actor);
  let data = bytes("To infinity and beyond!");
  let simple_sender = create_simple_sender(&mut setup);
  test_actor.send(&simple_sender, send(&data, server_address));

  expect_received(&mut test_actor, &data);
  setup.spec.terminate();
}

// "be able to deliver subsequent messages after address resolution failure"
#[test]
fn be_able_to_deliver_subsequent_messages_after_address_resolution_failure() {
  let mut setup = started("UdpResolutionFailure");
  let mut test_actor = setup.probe();
  let token = Message::new(Ack(1));
  let target = UdpEndpoint::named("some-unresolvable-host", 10000);
  let cmd = Send::new(bytes("Can't be delivered"), target.clone()).with_token(token.clone());
  let simple_sender = create_simple_sender(&mut setup);
  test_actor.send(&simple_sender, UdpCommand::Send(cmd));
  let failed = expect_failure(&mut test_actor);
  let failed = failed_send(&failed);
  assert_eq!(*failed.target(), target);
  assert!(matches!(failed.ack(), SendAck::NoAck(Some(kept)) if kept.is_same_object(&token)), "{failed:?}");

  let (server_address, _) = setup.bind(address(0), &test_actor);
  let data = bytes("To infinity and beyond!");
  test_actor.send(&simple_sender, send(&data, server_address));
  expect_received(&mut test_actor, &data);
  setup.spec.terminate();
}

// "be able to send several packet back and forth with binding"
#[test]
fn be_able_to_send_several_packet_back_and_forth_with_binding() {
  let mut setup = started("UdpBackAndForth");
  let mut test_actor = setup.probe();
  let (server_address, server) = setup.bind(address(4711), &test_actor);
  let (client_address, client) = setup.bind(address(4712), &test_actor);
  assert_eq!((server_address, client_address), (address(4711), address(4712)));
  let data = bytes("Fly little packet!");

  let check_sending_to_client = |test_actor: &mut TestProbe| {
    test_actor.send(&server, send(&data, client_address));
    assert_eq!(expect_received(test_actor, &data), server_address);
  };
  let check_sending_to_server = |test_actor: &mut TestProbe| {
    test_actor.send(&client, send(&data, server_address));
    assert_eq!(expect_received(test_actor, &data), client_address);
  };

  (0..20).for_each(|_| check_sending_to_server(&mut test_actor));
  (0..20).for_each(|_| check_sending_to_client(&mut test_actor));
  for i in 0..20 {
    if i % 2 == 0 {
      check_sending_to_server(&mut test_actor);
    } else {
      check_sending_to_client(&mut test_actor);
    }
  }
  setup.spec.terminate();
}

/// Binds with two options, and returns the requests that the transport got before the commander heard of it.
fn requests_of_a_bind(name: &str, options: &[UdpSocketOption]) -> Vec<UdpOpenRequest> {
  let mut setup = started(name);
  let test_actor = setup.probe();
  let mut commander = setup.probe();
  let bind = Bind::new(test_actor.ref_handle(), address(0)).with_options(options.to_vec());
  commander.send(&setup.io, UdpCommand::Bind(bind));
  let answer = commander.expect_msg_type_within::<UdpEvent>(wait());
  assert!(matches!(answer, UdpEvent::Bound(local) if local.port() != 0), "{answer:?}");
  let requests = setup.net.state().sockets.iter().map(|socket| socket.request.clone()).collect();
  setup.spec.terminate();
  requests
}

// "call SocketOption.beforeBind method before bind."
//
// The transport gets the options with the address to bind to, so that it can apply them before the bind.
#[test]
fn call_socket_option_before_bind_method_before_bind() {
  let options = [UdpSocketOption::Broadcast(true), InetSocketOption::ReuseAddress(true).into()];
  let requests = requests_of_a_bind("UdpBeforeBind", &options);
  assert_eq!(requests, [UdpOpenRequest::Bind { local: address(0), options: options.to_vec() }]);
}

// "call SocketOption.afterConnect method after binding."
//
// The commander hears of the bind only when the transport has said that the socket is open, which is after the
// last option. A transport that fails after the bind makes the command fail.
#[test]
fn call_socket_option_after_connect_method_after_binding() {
  let mut setup = started("UdpAfterBind");
  let test_actor = setup.probe();
  let mut commander = setup.probe();
  setup.net.state().failure = Some(IoError::new(IoErrorKind::Unsupported, IoPhase::Configure));
  commander.send(&setup.io, UdpCommand::Bind(Bind::new(test_actor.ref_handle(), address(4711))));
  let failed = expect_failure(&mut commander);
  assert!(matches!(failed.command().downcast_ref(), Some(UdpCommand::Bind(bind)) if bind.local() == address(4711)));

  let net = setup.net.clone();
  commander.await_cond(|| net.state().sockets[0].is_closed, wait());
  setup.bind(address(4711), &test_actor);
  setup.spec.terminate();
}

// "call DatagramChannelCreator.create method when opening channel"
//
// The transport makes one socket for one command.
#[test]
fn call_datagram_channel_creator_create_method_when_opening_channel() {
  assert_eq!(requests_of_a_bind("UdpCreate", &[]).len(), 1);
}

// "reply with CommandFailed when a simple sender socket option fails before registration"
#[test]
fn reply_with_command_failed_when_a_simple_sender_socket_option_fails_before_registration() {
  let mut setup = started("UdpSimpleSenderOption");
  let mut commander = setup.probe();
  let command = SimpleSender::new(vec![UdpSocketOption::Broadcast(true)]);
  setup.net.state().refusal = Some(IoError::new(IoErrorKind::Unsupported, IoPhase::Configure));
  commander.send(&setup.io, UdpCommand::SimpleSender(command.clone()));

  let failed = expect_failure(&mut commander);
  assert!(matches!(failed.command().downcast_ref(), Some(UdpCommand::SimpleSender(failed)) if *failed == command));
  setup.spec.terminate();
}

// The cases below are not in the original.

/// A socket cuts a datagram that is longer than its buffer, as `UdpListener.doReceive` does.
#[test]
fn a_datagram_longer_than_the_buffer_is_cut() {
  let mut config = UdpSettingsConfig::default();
  config.limits.direct_buffer_size = 4;
  let mut setup = UdpSetup::new("UdpCut", settings(config));
  let mut test_actor = setup.probe();
  let (server_address, server) = setup.bind(address(0), &test_actor);
  test_actor.send(&server, send(&bytes("123456"), server_address));
  expect_received(&mut test_actor, &bytes("1234"));
  setup.spec.terminate();
}

/// The place of a listener that has stopped is free for another one.
#[test]
fn a_bind_beyond_the_limit_fails_until_a_listener_stops() {
  let mut config = UdpSettingsConfig::default();
  config.limits.max_channels = Some(1);
  config.limits.selector_association_retries = 0;
  let mut setup = UdpSetup::new("UdpLimit", settings(config));
  let test_actor = setup.probe();
  let mut commander = setup.probe();
  let (_, server) = setup.bind(address(0), &test_actor);
  commander.send(&setup.io, UdpCommand::SimpleSender(SimpleSender::default()));
  let failed = expect_failure(&mut commander);
  assert!(matches!(failed.command().downcast_ref(), Some(UdpCommand::SimpleSender(_))));

  commander.watch(&server);
  unbind(&server, &mut commander);
  commander.expect_terminated(&server, wait());
  setup.spec.eventually(wait(), wait() / 100, || {
    commander.send(&setup.io, UdpCommand::SimpleSender(SimpleSender::default()));
    let answer = commander.expect_msg_type_within::<UdpEvent>(wait());
    assert!(matches!(answer, UdpEvent::SimpleSenderReady), "{answer:?}");
  });
  setup.spec.terminate();
}

/// A datagram that the host has no room for waits, and another one is refused meanwhile.
#[test]
fn a_datagram_waits_for_room() {
  let mut setup = started("UdpRoom");
  let mut test_actor = setup.probe();
  let (server_address, server) = setup.bind(address(0), &test_actor);
  let (net, key) = (setup.net.clone(), setup.net.state().sockets[0].key);
  let datagram = |ack| UdpCommand::Send(Send::new(bytes("data"), server_address).with_ack(Message::new(Ack(ack))));

  net.state().sockets[0].taking = Taking::HasNoRoom;
  test_actor.send(&server, datagram(1));
  test_actor.await_cond(|| net.state().sockets[0].write.is_some(), wait());
  test_actor.send(&server, datagram(2));
  let refused = expect_failure(&mut test_actor);
  let ack = failed_send(&refused).ack();
  assert!(matches!(ack, SendAck::Ack(ack) if ack.downcast_ref() == Some(&Ack(2))), "{ack:?}");

  net.state().sockets[0].taking = Taking::Takes;
  net.find_ready(key);
  assert_eq!(test_actor.expect_msg_type_within::<Ack>(wait()), Ack(1));
  expect_received(&mut test_actor, &bytes("data"));
  setup.spec.terminate();
}

/// A socket that breaks ends its listener, whether it reads or sends. The writer hears nothing.
#[test]
fn a_listener_ends_with_its_socket() {
  let mut setup = started("UdpBroken");
  let test_actor = setup.probe();
  let mut commander = setup.probe();
  let net = setup.net.clone();
  for (index, is_reading) in [true, false].into_iter().enumerate() {
    let (_, server) = setup.bind(address(0), &test_actor);
    commander.watch(&server);
    let key = net.state().sockets[index].key;
    if is_reading {
      net.state().sockets[index].inbox.push_back(Arrival::Breaks);
      net.find_ready(key);
    } else {
      net.state().sockets[index].taking = Taking::Breaks;
      commander.send(&server, send(&bytes("data"), address(4711)));
    }
    commander.expect_terminated(&server, wait());
    assert!(net.state().sockets[index].is_closed);
  }
  setup.spec.terminate();
}
