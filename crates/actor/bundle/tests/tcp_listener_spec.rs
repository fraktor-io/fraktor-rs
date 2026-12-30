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

//! Port of `TcpListenerSpec`, on a network in memory.
//!
//! `poll` stands for `ChannelAcceptable`, an accept that the network was asked for stands for the interest in
//! `OP_ACCEPT`, and the `Connected` of a started connection stands for the `WorkerForCommand`.

mod support {
  mod tcp_net;
  mod tcp_setup;
  use tcp_net::TcpNet;
  pub(super) use tcp_setup::{address, bind, expect_connected, wait, TcpSetup};
}

use std::num::NonZeroU32;
use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  io::tcp::protocol::{Bind, TcpCommand, TcpEvent},
  io::tcp::TcpSettings,
};
use fraktor_actor_port::io::{ids::ChannelKey, requests::AcceptMode, IoEvent};
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use support::{address, bind, expect_connected, wait, TcpSetup};

/// How long nothing may happen.
fn quiet() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(100))
}

/// A listener with a `batch-accept-limit` of 2, whose network finds it ready only when the test says so.
struct Listening {
  setup: TcpSetup,
  listener: ActorRef,
  key: ChannelKey,
}

impl Listening {
  fn new(name: &str, is_pull: bool) -> Self {
    let mut setup = TcpSetup::new(name, TcpSettings::new().with_batch_accept_limit(NonZeroU32::MIN.saturating_add(1)));
    setup.net.state().is_polled = true;
    let mut commander = setup.probe();
    let command = Bind::new(setup.bind_handler.ref_handle(), setup.endpoint).with_pull_mode(is_pull);
    let listener = bind(&setup.io, &mut commander, command);
    let key = setup.net.state().sockets[0].key;
    Self { setup, listener, key }
  }

  fn attempt_connection(&self) {
    let endpoint = self.setup.net.state().wire();
    self.setup.net.arrive(self.key, endpoint, address(1));
  }

  fn poll(&self) {
    self.setup.net.poll(self.key);
  }

  fn resume_accepting(&self, batch_size: i32) {
    self.listener.tell(TcpCommand::ResumeAccepting(batch_size), self.listener.no_sender());
  }

  fn expect_worker(&mut self) {
    let (_, local, _) = expect_connected(&mut self.setup.bind_handler);
    assert_eq!(local, self.setup.endpoint);
  }

  /// The network has had these requests, and the last one still waits.
  fn expect_accepts(&mut self, asked: &[AcceptMode]) {
    let net = self.setup.net.clone();
    let has_asked = || {
      let state = net.state();
      state.sockets[0].accept.is_some() && state.sockets[0].accepts == asked
    };
    self.setup.bind_handler.await_cond(has_asked, wait());
  }

  /// The network has had `count` requests, and none waits. The caller has given the listener time to ask.
  fn expect_no_accept(&self, count: usize) {
    let state = self.setup.net.state();
    assert_eq!((state.sockets[0].accept, state.sockets[0].accepts.len()), (None, count));
  }
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must register its ServerSocketChannel with its selector"
#[test]
fn registers_its_socket_with_its_selector() {
  let mut push = Listening::new("ListenerRegister", false);
  push.expect_accepts(&[AcceptMode::Wait]);
  push.setup.spec.terminate();

  let mut pull = Listening::new("ListenerRegisterPull", true);
  pull.setup.bind_handler.expect_no_message(quiet());
  pull.expect_no_accept(0);
  pull.setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must let the Bind commander know when binding is completed"
#[test]
fn tells_the_commander_when_the_binding_is_completed() {
  let mut setup = TcpSetup::new("ListenerBound", TcpSettings::new());
  setup.net.state().is_running = false;
  let mut commander = setup.probe();
  let bind = Bind::new(setup.bind_handler.ref_handle(), setup.endpoint);
  commander.send(&setup.io, TcpCommand::Bind(bind));
  let net = setup.net.clone();
  commander.await_cond(|| !net.state().sockets.is_empty(), wait());
  commander.expect_no_message(quiet());

  let mut state = net.state();
  let socket = &mut state.sockets[0];
  let (key, op) = (socket.key, socket.starting.take().expect("the host has not answered"));
  drop(state);
  net.post([IoEvent::Bound { key, op, local: setup.endpoint }]);

  let event = commander.expect_msg_type_within::<TcpEvent>(wait());
  assert!(matches!(event, TcpEvent::Bound(local) if local == setup.endpoint), "{event:?}");
  setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must accept acceptable connections and register them with its parent"
#[test]
fn accepts_as_many_connections_as_a_batch_has() {
  let mut listening = Listening::new("ListenerBatch", false);
  listening.expect_accepts(&[AcceptMode::Wait]);
  for _ in 0..3 {
    listening.attempt_connection();
  }

  listening.poll();
  listening.expect_worker();
  listening.expect_worker();
  listening.expect_accepts(&[AcceptMode::Wait, AcceptMode::Try, AcceptMode::Wait]);
  listening.setup.bind_handler.expect_no_message(quiet());

  listening.poll();
  listening.expect_worker();
  listening.setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must continue to accept connections after a previous accept"
#[test]
fn goes_on_to_accept_after_an_accept() {
  let mut listening = Listening::new("ListenerContinue", false);
  let mut asked = vec![AcceptMode::Wait];
  for _ in 0..2 {
    listening.expect_accepts(&asked);
    listening.attempt_connection();
    listening.poll();
    listening.expect_worker();
    listening.setup.bind_handler.expect_no_message(quiet());
    asked.extend([AcceptMode::Try, AcceptMode::Wait]);
  }
  listening.expect_accepts(&asked);
  listening.setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must not accept connections after a previous accept until read is re-enabled"
#[test]
fn accepts_in_pull_mode_only_what_it_is_asked_for() {
  let mut listening = Listening::new("ListenerPull", true);
  listening.attempt_connection();
  listening.setup.bind_handler.expect_no_message(quiet());
  listening.expect_no_accept(0);

  listening.resume_accepting(1);
  listening.expect_accepts(&[AcceptMode::Wait]);
  listening.poll();
  listening.expect_worker();
  listening.setup.bind_handler.expect_no_message(quiet());
  listening.expect_no_accept(1);

  listening.resume_accepting(2);
  listening.expect_accepts(&[AcceptMode::Wait; 2]);
  listening.attempt_connection();
  listening.poll();
  listening.expect_worker();
  listening.setup.bind_handler.expect_no_message(quiet());
  // One token is left.
  let asked = [AcceptMode::Wait, AcceptMode::Wait, AcceptMode::Try, AcceptMode::Wait];
  listening.expect_accepts(&asked);

  listening.attempt_connection();
  listening.poll();
  listening.expect_worker();
  listening.setup.bind_handler.expect_no_message(quiet());
  listening.expect_no_accept(asked.len());
  listening.setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must react to Unbind commands by replying with Unbound and stopping itself"
#[test]
fn answers_an_unbind_and_stops() {
  let mut listening = Listening::new("ListenerUnbind", false);
  let mut commander = listening.setup.probe();

  commander.send(&listening.listener, TcpCommand::Unbind);

  let answer = commander.receive_one(wait()).expect("an unbind is answered");
  assert!(matches!(answer.message().downcast_ref::<TcpEvent>(), Some(TcpEvent::Unbound)));
  assert_eq!(answer.sender(), &listening.listener);
  assert!(listening.setup.net.state().sockets[0].is_closed, "the answer comes after the close");
  commander.watch(&listening.listener);
  commander.expect_terminated(&listening.listener, wait());
  listening.setup.bind_server();
  listening.setup.spec.terminate();
}

// Ported from: actor-tests/src/test/scala/org/apache/pekko/io/TcpListenerSpec.scala
// - "A TcpListener must drop an incoming connection if it cannot be registered with a selector"
#[test]
fn drops_a_connection_that_finds_no_place() {
  let mut setup = TcpSetup::new("ListenerDrop", TcpSettings::new().with_max_channels(NonZeroU32::new(1)));
  setup.bind_server();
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
