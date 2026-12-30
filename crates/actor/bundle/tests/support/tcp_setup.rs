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
    tcp::protocol::{Bind, TcpCommand, TcpEvent},
    tcp::{TcpExtensionId, TcpSettings},
  },
};
use fraktor_actor_port::io::options::SocketOptions;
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

/// The extension on a network in memory. Mirrors `TcpIntegrationSpecSupport.TestSetup`.
pub struct TcpSetup {
  pub spec: FraktorSpec,
  pub net: TcpNet,
  pub io: ActorRef,
  pub endpoint: SocketAddr,
  pub bind_handler: TestProbe,
  pub bind_options: SocketOptions,
}

impl TcpSetup {
  pub fn new(name: &str, settings: TcpSettings) -> Self {
    let mut spec = FraktorSpec::new(name);
    let net = TcpNet::default();
    net.state().is_running = true;
    let id = TcpExtensionId::new(settings, Box::new(net.clone()));
    let io = manager_ref(&id, spec.system_mut()).expect("the extension starts");
    let (endpoint, bind_handler) = (address(4711), TestProbe::new(spec.system_mut()));
    Self { spec, net, io, endpoint, bind_handler, bind_options: SocketOptions::default() }
  }

  /// Starts the listener, and returns it.
  pub fn bind_server(&mut self) -> ActorRef {
    let mut commander = self.probe();
    let command = Bind::new(self.bind_handler.ref_handle(), self.endpoint).with_options(self.bind_options.clone());
    bind(&self.io, &mut commander, command)
  }

  pub fn probe(&mut self) -> TestProbe {
    TestProbe::new(self.spec.system_mut())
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
