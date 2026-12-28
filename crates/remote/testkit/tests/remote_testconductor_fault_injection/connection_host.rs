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

use std::{
  mem,
  sync::{Arc, Mutex, PoisonError},
  time::Duration,
};

use fraktor_remote_port::tcp::{
  ConnectTarget, ConnectionAcceptor, ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort,
  RemoteTcpConnectorPort, RemoteTcpIncomingPort, RemoteTcpObserver,
};
use fraktor_remote_testkit::{
  testconductor::{network::NodeKey, throttle_domain::Direction, RoleName},
  FakeClock,
};
use serde::Deserialize;

use crate::support::TestNodes;

/// The bytes of one token of the model.
const BYTES_PER_TOKEN: usize = 100;
/// One token in the 100 milliseconds of a step of the model.
const RATE_MBIT: f32 = 0.008;

/// How a connection has ended for a node.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum End {
  #[default]
  Open,
  Closed,
  ConfirmedClosed,
  Aborted,
  PeerClosed,
  ErrorClosed,
}

/// What the nodes see of a step.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct View {
  /// The write of `a` without an acknowledgement, in tokens.
  pub(crate) refused: usize,
  pub(crate) heard_by_a: usize,
  pub(crate) heard_by_b: usize,
  pub(crate) end_of_a: End,
  pub(crate) end_of_b: End,
}

type Slot = Arc<Mutex<Option<Box<dyn RemoteTcpConnectionPort>>>>;

struct Observer(Slot);

impl RemoteTcpObserver for Observer {
  fn connected(&self, mut connection: Box<dyn RemoteTcpConnectionPort>) {
    connection.resume_reading();
    let earlier = self.0.lock().unwrap_or_else(PoisonError::into_inner).replace(connection);
    drop(earlier);
  }

  fn connect_failed(&self, reason: String) {
    panic!("the connection fails: {reason}");
  }

  fn events_ready(&self) {}
}

struct Acceptor(Slot);

impl ConnectionAcceptor for Acceptor {
  fn accepted(&self, connection: Box<dyn RemoteTcpIncomingPort>) {
    connection.register(Box::new(Observer(self.0.clone())));
  }
}

/// What one node has of the connection.
#[derive(Default)]
struct Side {
  connection: Slot,
  heard: usize,
  unacknowledged: usize,
  end: End,
  /// Whether the test asks for each read. Otherwise a read always waits.
  reads_on_demand: bool,
}

impl Side {
  fn write(&mut self, tokens: usize) {
    self.unacknowledged = tokens;
    self.with_connection(|connection| connection.write(vec![0; tokens * BYTES_PER_TOKEN]));
  }

  fn with_connection(&self, act: impl FnOnce(&mut Box<dyn RemoteTcpConnectionPort>)) {
    let mut slot = self.connection.lock().unwrap_or_else(PoisonError::into_inner);
    act(slot.as_mut().expect("the nodes are connected"));
  }

  fn poll(&mut self) {
    let mut slot = self.connection.lock().unwrap_or_else(PoisonError::into_inner);
    let Some(connection) = slot.as_mut() else { return };
    while let Some(event) = connection.poll_event() {
      let end = match event {
        | ConnectionEvent::Received(bytes) => {
          assert_eq!(self.end, End::Open, "bytes after the end");
          self.heard += bytes.len() / BYTES_PER_TOKEN;
          if !self.reads_on_demand {
            connection.resume_reading();
          }
          continue;
        },
        | ConnectionEvent::WriteAck => {
          self.unacknowledged = 0;
          continue;
        },
        | ConnectionEvent::Closed => End::Closed,
        | ConnectionEvent::ConfirmedClosed => End::ConfirmedClosed,
        | ConnectionEvent::Aborted => End::Aborted,
        | ConnectionEvent::PeerClosed => End::PeerClosed,
        | ConnectionEvent::ErrorClosed(_) => End::ErrorClosed,
      };
      self.unacknowledged = 0;
      self.end = end;
    }
  }
}

/// A connection from `a` to `b`, and the test conductor of both.
pub(crate) struct ConnectionHost {
  nodes: TestNodes,
  clock: Arc<FakeClock>,
  a: Side,
  b: Side,
}

impl ConnectionHost {
  pub(crate) fn new() -> Self {
    let clock = Arc::new(FakeClock::new(2_000_000_000));
    let nodes = TestNodes::start(Duration::from_secs(10), Arc::clone(&clock));
    let mut host = Self { nodes, clock, a: Side::default(), b: Side::default() };
    for (node, side) in [("a", &host.a), ("b", &host.b)] {
      host.nodes.network.listen(NodeKey::new(node, 1), Box::new(Acceptor(side.connection.clone())));
    }
    host.connect();
    host
  }

  /// `a` connects to `b`.
  pub(crate) fn connect(&mut self) {
    self.open("a", "b", self.a.connection.clone());
  }

  /// `b` connects to `a`, which lets go of its earlier connection, and may not get this one.
  pub(crate) fn peer_connects(&mut self) {
    let earlier = self.a.connection.lock().unwrap_or_else(PoisonError::into_inner).take();
    drop(earlier);
    self.open("b", "a", self.b.connection.clone());
  }

  fn open(&mut self, from: &str, to: &str, near: Slot) {
    let target =
      ConnectTarget { host: to.to_owned(), port: 1, local_host: None, connect_timeout: Duration::from_secs(1) };
    self.nodes.network.connector(NodeKey::new(from, 1)).connect(&target, Box::new(Observer(near)));
    self.a.reads_on_demand = false;
  }

  pub(crate) fn say(&mut self, tokens: usize) {
    self.a.write(tokens);
  }

  pub(crate) fn hear(&mut self, tokens: usize) {
    self.b.write(tokens);
  }

  fn command(&mut self, direction: Direction, rate_mbit: f32) {
    let (a, b) = (RoleName::new("a"), RoleName::new("b"));
    let done = self.nodes.conductors[0].throttle(a, b, direction, rate_mbit).expect("the injector is on");
    self.nodes.settle(done).expect("`a` confirms the command");
  }

  pub(crate) fn throttle(&mut self, direction: Direction) {
    self.command(direction, RATE_MBIT);
  }

  pub(crate) fn blackhole(&mut self, direction: Direction) {
    self.command(direction, 0.0);
  }

  pub(crate) fn pass_through(&mut self, direction: Direction) {
    self.command(direction, -1.0);
  }

  pub(crate) fn later(&self) {
    self.clock.advance(Duration::from_millis(100));
    self.nodes.network.run_due();
  }

  /// `a` ends its output, and reads only when the test asks for it from now on.
  pub(crate) fn confirmed_close(&mut self) {
    self.a.reads_on_demand = true;
    self.a.with_connection(|connection| connection.close(ConnectionCloseCommand::ConfirmedClose));
  }

  pub(crate) fn read(&mut self) {
    self.a.with_connection(|connection| connection.resume_reading());
  }

  /// Ends the connection from the side of `node`. The players ignore this command, as in Pekko.
  pub(crate) fn end(&mut self, node: &str, is_reset: bool) {
    let peer = if node == "a" { "b" } else { "a" };
    let (node, peer) = (NodeKey::new(node, 1), NodeKey::new(peer, 1));
    if is_reset {
      self.nodes.network.abort(&node, &peer);
    } else {
      self.nodes.network.disconnect(&node, &peer);
    }
  }

  /// Returns what the nodes have seen since the last call.
  pub(crate) fn view(&mut self) -> View {
    self.a.poll();
    self.b.poll();
    View {
      refused: self.a.unacknowledged,
      heard_by_a: mem::take(&mut self.a.heard),
      heard_by_b: mem::take(&mut self.b.heard),
      end_of_a: mem::take(&mut self.a.end),
      end_of_b: mem::take(&mut self.b.end),
    }
  }

  pub(crate) fn finish(&mut self) {
    self.nodes.finish();
  }
}
