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

use super::{NodeKey, SimulatedConnection, SimulatedNetwork, WeakNetwork};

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
  /// The connection is there at once. The peer learns only from it who connects, and then takes it, ends it,
  /// or lets it wait (`ThrottlerTransportAdapter.scala:298-312,339-342,489-515`).
  fn connect(&self, target: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    let peer = NodeKey::new(target.host.clone(), target.port);
    let client: Arc<dyn RemoteTcpObserver> = Arc::from(observer);
    let connected = SimulatedNetwork::upgrade(&self.network).and_then(|network| {
      let now = network.now();
      let connected = network.board().connect(now, (&self.node, &client), &peer);
      connected.map(|(number, told)| (network, number, told))
    });
    match connected {
      | Some((network, number, told)) => {
        client.connected(Box::new(SimulatedConnection::new(self.network.clone(), number)));
        told.send(&network);
      },
      | None => client.connect_failed("Connection refused".to_owned()),
    }
  }
}
