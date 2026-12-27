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

use fraktor_remote_port::tcp::{RemoteTcpIncomingPort, RemoteTcpObserver};

use super::{NodeKey, SimulatedConnection, SimulatedNetwork, WeakNetwork};

/// A connection that waits for the stream of the node that has accepted it.
pub(super) struct SimulatedIncoming {
  network: WeakNetwork,
  /// Who connects, until the connection is there.
  client: Option<(NodeKey, Arc<dyn RemoteTcpObserver>)>,
  node: NodeKey,
}

impl SimulatedIncoming {
  pub(super) const fn new(network: WeakNetwork, client: (NodeKey, Arc<dyn RemoteTcpObserver>), node: NodeKey) -> Self {
    Self { network, client: Some(client), node }
  }
}

impl RemoteTcpIncomingPort for SimulatedIncoming {
  fn register(mut self: Box<Self>, observer: Box<dyn RemoteTcpObserver>) {
    let server: Arc<dyn RemoteTcpObserver> = Arc::from(observer);
    let Some(network) = SimulatedNetwork::upgrade(&self.network) else {
      server.connect_failed("the network is gone".to_owned());
      return;
    };
    let Some((from, client)) = self.client.take() else { return };
    let now = network.now();
    let (near, far) =
      network.board().connect(now, (from, Arc::clone(&client)), (self.node.clone(), Arc::clone(&server)));
    server.connected(Box::new(SimulatedConnection::new(self.network.clone(), far)));
    client.connected(Box::new(SimulatedConnection::new(self.network.clone(), near)));
  }
}

impl Drop for SimulatedIncoming {
  fn drop(&mut self) {
    if let Some((_, client)) = self.client.take() {
      client.connect_failed("Connection reset by peer".to_owned());
    }
  }
}
