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

//! Two actor systems that take part in one multi-node test over a simulated network.

use std::{
  net::{Ipv4Addr, SocketAddr},
  sync::Arc,
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  address::AddressFromUriString, extension::ExtensionId, setup::ActorSystemSetup,
};
use fraktor_remote_testkit::{
  testconductor::{
    extension::{Pending, TestConductor, TestConductorError, TestConductorExt, TestConductorSetup},
    network::SimulatedNetwork,
    RoleName, TestConductorSettings,
  },
  FakeClock,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

/// The nodes `a`, which runs the controller, and `b`.
pub(crate) struct TestNodes {
  pub(crate) specs: Vec<FraktorSpec>,
  pub(crate) conductors: Vec<Arc<TestConductorExt>>,
  pub(crate) network: SimulatedNetwork,
}

impl TestNodes {
  /// Starts both nodes on a network that follows `clock`.
  pub(crate) fn start(barrier_timeout: Duration, clock: Arc<FakeClock>) -> Self {
    let network = SimulatedNetwork::new(clock);
    let mut nodes = Self { specs: Vec::new(), conductors: Vec::new(), network };
    let probe = FraktorSpec::new("dilation");
    let limit = probe.test_kit_settings().dilated(barrier_timeout);
    let settings = TestConductorSettings::new(limit).with_query_timeout(limit);
    for name in ["a", "b"] {
      let address = AddressFromUriString::apply(&format!("pekko://{name}@{name}:1"));
      let setup = TestConductorSetup::new(address, nodes.network.clone(), settings).with_test_transport(true);
      let mut spec = FraktorSpec::with_setup(name, ActorSystemSetup::empty().with_setup(setup));
      nodes.conductors.push(TestConductor.get(spec.system_mut()).expect("the setup is complete"));
      nodes.specs.push(spec);
    }
    let port = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let first = nodes.conductors[0].start_controller(2, RoleName::new("a"), port).expect("the port is free");
    let controller = nodes.conductors[0].sock_addr().expect("the controller runs");
    let controller = nodes.settle(controller).expect("the controller listens");
    let second = nodes.conductors[1].start_client(RoleName::new("b"), controller).expect("no client runs");
    assert_eq!(nodes.settle(first).expect("both nodes are there"), controller);
    nodes.settle(second).expect("both nodes are there");
    nodes
  }

  pub(crate) fn turn(&mut self) {
    self.specs.iter_mut().for_each(|spec| spec.system_mut().run_until_idle());
  }

  /// Runs both systems until the answer is there.
  pub(crate) fn settle<T: 'static>(&mut self, pending: Pending<T>) -> Result<T, TestConductorError> {
    while !pending.is_completed() {
      self.turn();
      thread::yield_now();
    }
    pending.wait(Duration::ZERO)
  }

  pub(crate) fn finish(&mut self) {
    self.specs.iter_mut().for_each(FraktorSpec::terminate);
  }
}
