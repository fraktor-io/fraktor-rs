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

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent, RemoteTcpConnectionPort};

use super::{SimulatedNetwork, WeakNetwork};

/// One end of a connection, as its stream has it. Dropping it resets a connection that still goes on.
pub(super) struct SimulatedConnection {
  network: WeakNetwork,
  number: u64,
}

impl SimulatedConnection {
  pub(super) const fn new(network: WeakNetwork, number: u64) -> Self {
    Self { network, number }
  }
}

impl RemoteTcpConnectionPort for SimulatedConnection {
  fn write(&mut self, bytes: Vec<u8>) {
    if let Some(network) = SimulatedNetwork::upgrade(&self.network) {
      let now = network.now();
      let told = network.board().write(now, self.number, bytes);
      told.send(&network);
    }
  }

  fn resume_reading(&mut self) {
    if let Some(network) = SimulatedNetwork::upgrade(&self.network) {
      let told = network.board().resume_reading(self.number);
      told.send(&network);
    }
  }

  fn close(&mut self, command: ConnectionCloseCommand) {
    if let Some(network) = SimulatedNetwork::upgrade(&self.network) {
      let told = network.board().close(self.number, command);
      told.send(&network);
    }
  }

  fn poll_event(&mut self) -> Option<ConnectionEvent> {
    let network = SimulatedNetwork::upgrade(&self.network)?;
    let event = network.board().poll_event(self.number);
    event
  }
}

impl Drop for SimulatedConnection {
  fn drop(&mut self) {
    if let Some(network) = SimulatedNetwork::upgrade(&self.network) {
      let told = network.board().forget(self.number);
      told.send(&network);
    }
  }
}
