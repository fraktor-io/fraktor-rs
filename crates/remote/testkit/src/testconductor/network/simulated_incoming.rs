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

use super::{SimulatedConnection, SimulatedNetwork, WeakNetwork};

/// A connection that waits for the stream of the node that has accepted it (`WaitUpstreamListener`).
/// Dropping it resets the connection.
pub(super) struct SimulatedIncoming {
  network: WeakNetwork,
  /// The number of the end, until a stream has it.
  number: Option<u64>,
}

impl SimulatedIncoming {
  pub(super) const fn new(network: WeakNetwork, number: u64) -> Self {
    Self { network, number: Some(number) }
  }
}

impl RemoteTcpIncomingPort for SimulatedIncoming {
  fn register(mut self: Box<Self>, observer: Box<dyn RemoteTcpObserver>) {
    let server: Arc<dyn RemoteTcpObserver> = Arc::from(observer);
    let Some(network) = SimulatedNetwork::upgrade(&self.network) else {
      server.connect_failed("the network is gone".to_owned());
      return;
    };
    let Some(number) = self.number.take() else { return };
    let now = network.now();
    let told = network.board().register(now, number, Arc::clone(&server));
    server.connected(Box::new(SimulatedConnection::new(self.network.clone(), number)));
    told.send(&network);
  }
}

impl Drop for SimulatedIncoming {
  fn drop(&mut self) {
    // The end goes as that of a connection whose stream has dropped it.
    if let Some(number) = self.number.take() {
      drop(SimulatedConnection::new(self.network.clone(), number));
    }
  }
}
