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

//! TCP in an actor system with threads, on a network in memory.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef,
  io::{
    manager_ref,
    tcp::protocol::{Bind, CommandFailed, Connect, Register, TcpCommand, TcpEvent},
    tcp::{TcpExtensionId, TcpSettings},
  },
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use super::TcpNet;

pub fn wait() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

pub fn address(port: u16) -> SocketAddr {
  (Ipv4Addr::LOCALHOST, port).into()
}

/// The answer to a command that failed.
pub fn expect_failure(probe: &mut TestProbe) -> CommandFailed {
  match probe.expect_msg_type_within::<TcpEvent>(wait()) {
    | TcpEvent::CommandFailed(failed) => failed,
    | other => panic!("{other:?} is no failure"),
  }
}

/// An actor of a connection, and the handler that is registered at it.
pub type Side = (ActorRef, TestProbe);

/// The extension on a network in memory. Mirrors `TcpIntegrationSpecSupport.TestSetup`.
pub struct TcpSetup {
  pub spec: FraktorSpec,
  pub net: TcpNet,
  pub io: ActorRef,
  pub endpoint: SocketAddr,
  pub bind_handler: TestProbe,
}

impl TcpSetup {
  pub fn new(name: &str, settings: TcpSettings) -> Self {
    let mut spec = FraktorSpec::new(name);
    let net = TcpNet::default();
    net.state().is_running = true;
    let id = TcpExtensionId::new(settings, Box::new(net.clone()));
    let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
    let (endpoint, bind_handler) = (address(4711), TestProbe::new(spec.system_mut()));
    Self { spec, net, io, endpoint, bind_handler }
  }

  /// Starts the listener, and returns it.
  pub fn bind_server(&mut self) -> ActorRef {
    let mut commander = self.probe();
    bind(&self.io, &mut commander, Bind::new(self.bind_handler.ref_handle(), self.endpoint))
  }

  pub fn probe(&mut self) -> TestProbe {
    TestProbe::new(self.spec.system_mut())
  }

  /// Connects to the listener, and returns the client side and the server side.
  ///
  /// Mirrors `establishNewClientConnection`.
  pub fn establish(&mut self) -> (Side, Side) {
    let mut commander = self.probe();
    commander.send(&self.io, TcpCommand::Connect(Connect::new(self.endpoint)));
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

/// Binds a listener, which is the sender of the answer.
pub fn bind(io: &ActorRef, commander: &mut TestProbe, bind: Bind) -> ActorRef {
  let local = bind.local();
  commander.send(io, TcpCommand::Bind(bind));
  let answer = commander.receive_one(wait()).expect("a bind is answered");
  let event = answer.message().downcast_ref::<TcpEvent>();
  assert!(matches!(event, Some(TcpEvent::Bound(bound)) if *bound == local), "{event:?}");
  answer.sender().clone()
}

/// The remote and the local address of a new connection, and its actor.
pub fn expect_connected(probe: &mut TestProbe) -> (SocketAddr, SocketAddr, ActorRef) {
  let answer = probe.receive_one(wait()).expect("a connect is answered");
  match answer.message().downcast_ref::<TcpEvent>() {
    | Some(TcpEvent::Connected { remote, local }) => (*remote, *local, answer.sender().clone()),
    | other => panic!("{other:?} is no connection"),
  }
}
