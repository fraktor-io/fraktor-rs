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

//! The two sides of a TCP connection.

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  io::tcp::protocol::{Connect, Register, TcpCommand},
};
use fraktor_actor_port::io::options::SocketOptions;
use fraktor_testkit::test_kit::TestProbe;

use super::{expect_connected, TcpSetup};

/// An actor of a connection, and the handler that is registered at it.
pub type Side = (ActorRef, TestProbe);

impl TcpSetup {
  /// Connects without options.
  pub fn establish(&mut self) -> (Side, Side) {
    self.establish_with(SocketOptions::default())
  }

  /// Connects to the listener, and returns the client side and the server side.
  ///
  /// Mirrors `establishNewClientConnection`.
  pub fn establish_with(&mut self, options: SocketOptions) -> (Side, Side) {
    let mut commander = self.probe();
    let command = Connect::new(self.endpoint).with_options(options);
    commander.send(&self.io, TcpCommand::Connect(command));
    let (remote, client_address, client) = expect_connected(&mut commander);
    assert_eq!(remote, self.endpoint);
    let client_handler = self.probe();
    client.tell(TcpCommand::Register(Register::new(client_handler.ref_handle())), client.no_sender());

    let (remote, local, server) = expect_connected(&mut self.bind_handler);
    assert_eq!((remote, local), (client_address, self.endpoint));
    let server_handler = self.probe();
    server.tell(TcpCommand::Register(Register::new(server_handler.ref_handle())), server.no_sender());
    ((client, client_handler), (server, server_handler))
  }
}
