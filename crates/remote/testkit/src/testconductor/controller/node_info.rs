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

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, address::AddressDisplay};
use fraktor_actor_kernel_domain::actor::Address;

use crate::testconductor::RoleName;

/// A client registers with the controller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeInfo {
  /// The role of the client.
  pub name: RoleName,
  /// The address of its actor system.
  pub addr: Address,
  /// The actor that has its connection.
  pub fsm: ActorRef,
}

impl fmt::Display for NodeInfo {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "NodeInfo({},{},{})", self.name, AddressDisplay::new(&self.addr), self.fsm)
  }
}
