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

use fraktor_actor_kernel_domain::actor::Address;

/// The host and the port of a node, by which the network knows it
/// (`nakedAddress` in `ThrottlerTransportAdapter.scala:292`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct NodeKey {
  host: String,
  port: u16,
}

impl NodeKey {
  /// Creates the key of the node at `host` and `port`.
  #[must_use]
  pub fn new(host: impl Into<String>, port: u16) -> Self {
    Self { host: host.into(), port }
  }

  /// Returns the key of `address`. A part that the address lacks is empty or 0.
  #[must_use]
  pub fn of(address: &Address) -> Self {
    Self::new(address.host().unwrap_or_default(), address.port().unwrap_or_default())
  }
}
