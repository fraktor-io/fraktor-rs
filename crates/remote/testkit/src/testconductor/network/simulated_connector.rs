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

use super::{NodeKey, SimulatedIncoming, SimulatedNetwork, WeakNetwork};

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
  fn connect(&self, target: &ConnectTarget, observer: Box<dyn RemoteTcpObserver>) {
    let peer = NodeKey::new(target.host.clone(), target.port);
    let acceptor = SimulatedNetwork::upgrade(&self.network).and_then(|network| {
      let acceptor = network.board().listeners.get(&peer).cloned();
      acceptor
    });
    match acceptor {
      | Some(acceptor) => acceptor.accepted(Box::new(SimulatedIncoming::new(
        self.network.clone(),
        (self.node.clone(), Arc::from(observer)),
        peer,
      ))),
      | None => observer.connect_failed("Connection refused".to_owned()),
    }
  }
}
