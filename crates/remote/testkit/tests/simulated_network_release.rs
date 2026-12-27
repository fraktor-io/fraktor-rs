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

//! A simulated network is freed with its last owner. Open connections and actor systems that have ended do
//! not keep it.

mod support {
  mod test_nodes;

  pub(super) use test_nodes::TestNodes;
}

use std::{
  sync::{Arc, Mutex, Weak},
  time::Duration,
};

use fraktor_remote_port::tcp::{
  ConnectTarget, ConnectionAcceptor, RemoteTcpConnectionPort, RemoteTcpConnectorPort, RemoteTcpIncomingPort,
  RemoteTcpObserver,
};
use fraktor_remote_testkit::{
  testconductor::network::{NodeKey, SimulatedNetwork},
  FakeClock,
};

use support::TestNodes;

type Connections = Arc<Mutex<Vec<Box<dyn RemoteTcpConnectionPort>>>>;

struct Observer(Connections);

impl RemoteTcpObserver for Observer {
  fn connected(&self, connection: Box<dyn RemoteTcpConnectionPort>) {
    self.0.lock().expect("no panic").push(connection);
  }

  fn connect_failed(&self, reason: String) {
    panic!("the connection fails: {reason}");
  }

  fn events_ready(&self) {}
}

/// Lives as long as the network that it listens to.
struct Acceptor {
  connections: Connections,
  _owned_by_network: Arc<()>,
}

impl ConnectionAcceptor for Acceptor {
  fn accepted(&self, connection: Box<dyn RemoteTcpIncomingPort>) {
    connection.register(Box::new(Observer(self.connections.clone())));
  }
}

/// Lets `b` listen, and returns what is freed together with the network.
fn listen(network: &SimulatedNetwork, connections: &Connections) -> Weak<()> {
  let owned = Arc::new(());
  let freed = Arc::downgrade(&owned);
  let acceptor = Acceptor { connections: connections.clone(), _owned_by_network: owned };
  network.listen(NodeKey::new("b", 1), Box::new(acceptor));
  freed
}

#[test]
fn open_connections_do_not_keep_the_network() {
  let network = SimulatedNetwork::new(Arc::new(FakeClock::new(0)));
  let connections = Connections::default();
  let freed = listen(&network, &connections);
  let connector = network.connector(NodeKey::new("a", 1));
  let target =
    ConnectTarget { host: "b".to_owned(), port: 1, local_host: None, connect_timeout: Duration::from_secs(1) };
  connector.connect(&target, Box::new(Observer(connections.clone())));
  assert_eq!(connections.lock().expect("no panic").len(), 2);
  assert!(freed.upgrade().is_some());
  drop(network);
  assert!(freed.upgrade().is_none(), "the connections and the connector keep the network");
}

#[test]
fn ended_actor_systems_do_not_keep_the_network() {
  let mut nodes = TestNodes::start(Duration::from_secs(10), Arc::new(FakeClock::new(0)));
  let freed = listen(&nodes.network, &Connections::default());
  nodes.finish();
  assert!(freed.upgrade().is_some());
  drop(nodes);
  assert!(freed.upgrade().is_none(), "the conductor or a player keeps the network");
}
