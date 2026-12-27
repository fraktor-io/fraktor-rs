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

use std::fmt;

use fraktor_actor_kernel::kernel::actor::setup::Setup;
use fraktor_actor_kernel_domain::actor::Address;

use crate::testconductor::{network::SimulatedNetwork, TestConductorSettings};

/// Where the node of an actor system is, and how it takes part in a multi-node test.
#[derive(Clone)]
pub struct TestConductorSetup {
  address: Address,
  network: SimulatedNetwork,
  settings: TestConductorSettings,
  is_test_transport: bool,
}

impl TestConductorSetup {
  /// Creates the setup of the node at `address`, whose failure injector is off.
  #[must_use]
  pub const fn new(address: Address, network: SimulatedNetwork, settings: TestConductorSettings) -> Self {
    Self { address, network, settings, is_test_transport: false }
  }

  /// Sets whether the failure injector is on (`testTransport` in `MultiNodeSpec.scala:91`).
  #[must_use]
  pub fn with_test_transport(self, on: bool) -> Self {
    Self { is_test_transport: on, ..self }
  }

  /// Returns the address of the node.
  #[must_use]
  pub const fn address(&self) -> &Address {
    &self.address
  }

  pub(in crate::testconductor) const fn network(&self) -> &SimulatedNetwork {
    &self.network
  }

  pub(in crate::testconductor) const fn settings(&self) -> &TestConductorSettings {
    &self.settings
  }

  pub(in crate::testconductor) const fn is_test_transport(&self) -> bool {
    self.is_test_transport
  }
}

impl fmt::Debug for TestConductorSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("TestConductorSetup").field("address", &self.address).finish_non_exhaustive()
  }
}

impl Setup for TestConductorSetup {}
