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

//! A connection from `a` to `b` whose ends a test drives itself.

use std::{
  iter,
  sync::{Arc, Mutex, Weak},
  time::Duration,
};

use fraktor_remote_port::tcp::{
  ConnectTarget, ConnectionAcceptor, ConnectionEvent, RemoteTcpConnectionPort, RemoteTcpConnectorPort,
  RemoteTcpIncomingPort, RemoteTcpObserver,
};
use fraktor_remote_testkit::testconductor::network::{NodeKey, SimulatedNetwork};

pub(crate) type End = Option<Box<dyn RemoteTcpConnectionPort>>;
pub(crate) type Slot = Arc<Mutex<End>>;

/// Puts the end that a node gets into the slot.
pub(crate) struct Observer(pub(crate) Slot);

impl RemoteTcpObserver for Observer {
  fn connected(&self, connection: Box<dyn RemoteTcpConnectionPort>) {
    let earlier = self.0.lock().expect("no panic").replace(connection);
    assert!(earlier.is_none(), "one connection for each end");
  }

  fn connect_failed(&self, reason: String) {
    panic!("the connection fails: {reason}");
  }

  fn events_ready(&self) {}
}

/// Lives as long as the network that it listens to.
struct Acceptor {
  slot: Slot,
  _owned_by_network: Arc<()>,
}

impl ConnectionAcceptor for Acceptor {
  fn accepted(&self, connection: Box<dyn RemoteTcpIncomingPort>) {
    connection.register(Box::new(Observer(self.slot.clone())));
  }
}

/// Both ends of the connection.
pub(crate) struct ConnectionPair {
  pub(crate) a: Box<dyn RemoteTcpConnectionPort>,
  pub(crate) b: Box<dyn RemoteTcpConnectionPort>,
  /// Is freed together with the network.
  pub(crate) network_alive: Weak<()>,
}

impl ConnectionPair {
  pub(crate) fn open(network: &SimulatedNetwork) -> Self {
    let (a, b, network_alive) = Self::connect(network);
    Self { a, b: take(&b).expect("`b` is connected"), network_alive }
  }

  /// Connects `a` to `b`, and returns the end of `a` and where `b` gets its own one.
  pub(crate) fn connect(network: &SimulatedNetwork) -> (Box<dyn RemoteTcpConnectionPort>, Slot, Weak<()>) {
    let b = Slot::default();
    let owned = Arc::new(());
    let network_alive = Arc::downgrade(&owned);
    network.listen(NodeKey::new("b", 1), Box::new(Acceptor { slot: b.clone(), _owned_by_network: owned }));
    (connect_a(network), b, network_alive)
  }
}

/// Connects `a` to the node that listens as `b`.
pub(crate) fn connect_a(network: &SimulatedNetwork) -> Box<dyn RemoteTcpConnectionPort> {
  let target =
    ConnectTarget { host: "b".to_owned(), port: 1, local_host: None, connect_timeout: Duration::from_secs(1) };
  let slot = Slot::default();
  network.connector(NodeKey::new("a", 1)).connect(&target, Box::new(Observer(slot.clone())));
  take(&slot).expect("`a` is connected at once")
}

/// Takes the end that a node has got.
pub(crate) fn take(slot: &Slot) -> End {
  slot.lock().expect("no panic").take()
}

/// Reads once, and returns all events that are there.
pub(crate) fn read(connection: &mut Box<dyn RemoteTcpConnectionPort>) -> Vec<ConnectionEvent> {
  connection.resume_reading();
  events(connection)
}

/// Returns all events that are there.
pub(crate) fn events(connection: &mut Box<dyn RemoteTcpConnectionPort>) -> Vec<ConnectionEvent> {
  iter::from_fn(|| connection.poll_event()).collect()
}
