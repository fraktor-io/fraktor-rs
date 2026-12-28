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

use std::sync::Arc;

use fraktor_remote_port::tcp::{ConnectTarget, RemoteTcpConnectorPort, RemoteTcpObserver};

use super::{NodeKey, SimulatedConnection, SimulatedIncoming, SimulatedNetwork, WeakNetwork};

/// Opens the connections of one node.
pub struct SimulatedConnector {
  network: WeakNetwork,
  node: NodeKey,
}

impl SimulatedConnector {
  pub(super) const fn new(network: WeakNetwork, node: NodeKey) -> Self {
    Self { network, node }
  }
}

impl RemoteTcpConnectorPort for SimulatedConnector {
  /// The connection of a node that the peer drops is there and ends at once, because the peer learns only
  /// from the connection who connects (`ThrottlerTransportAdapter.scala:298-312,489-515`).
  fn connect(&self, target: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    let peer = NodeKey::new(target.host.clone(), target.port);
    let client: Arc<dyn RemoteTcpObserver> = Arc::from(observer);
    let found = SimulatedNetwork::upgrade(&self.network).and_then(|network| {
      let mut board = network.board();
      let acceptor = board.listeners.get(&peer).cloned()?;
      Some((acceptor, board.turn_away((&self.node, &client), &peer)))
    });
    match found {
      | Some((_, Some(number))) => {
        client.connected(Box::new(SimulatedConnection::new(self.network.clone(), number)));
      },
      | Some((acceptor, None)) => {
        acceptor.accepted(Box::new(SimulatedIncoming::new(self.network.clone(), (self.node.clone(), client), peer)));
      },
      | None => client.connect_failed("Connection refused".to_owned()),
    }
  }
}
