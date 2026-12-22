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

//! Routing logic that selects the first routee for balancing pools.

use crate::kernel::message::Message;
use crate::kernel::routing::{Routee, RoutingLogic};

/// Selects the first routee; balancing across routees is performed by the
/// dispatcher.
///
/// Mirrors `org.apache.pekko.routing.BalancingRoutingLogic`
/// (`routing/Balancing.scala:38-41`).
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct BalancingRoutingLogic;

impl BalancingRoutingLogic {
  /// Creates a new `BalancingRoutingLogic`.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl RoutingLogic for BalancingRoutingLogic {
  fn select(&self, _message: &Message, routees: &[Routee]) -> Routee {
    routees.first().cloned().unwrap_or(Routee::NoRoutee)
  }
}
