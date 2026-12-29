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

use fraktor_remote_port::tcp::{ConnectionAcceptor, RemoteTcpObserver};

use super::{SimulatedIncoming, SimulatedNetwork};

/// The listeners to hand new connections, the observers to tell of new events, and those to let go, once the
/// lock of the network is free.
#[derive(Default)]
#[must_use]
pub(super) struct Notifications {
  /// Each listener with the number of its end.
  accepted: Vec<(Arc<dyn ConnectionAcceptor>, u64)>,
  ready: Vec<Arc<dyn RemoteTcpObserver>>,
  released: Vec<Arc<dyn RemoteTcpObserver>>,
}

impl Notifications {
  pub(super) fn accept(&mut self, acceptor: Arc<dyn ConnectionAcceptor>, number: u64) {
    self.accepted.push((acceptor, number));
  }

  pub(super) fn add(&mut self, observer: &Arc<dyn RemoteTcpObserver>) {
    self.ready.push(Arc::clone(observer));
  }

  pub(super) fn release(&mut self, observer: Arc<dyn RemoteTcpObserver>) {
    self.released.push(observer);
  }

  pub(super) fn send(self, network: &SimulatedNetwork) {
    for (acceptor, number) in self.accepted {
      acceptor.accepted(Box::new(SimulatedIncoming::new(network.downgrade(), number)));
    }
    for observer in self.ready {
      observer.events_ready();
    }
    drop(self.released);
  }
}
