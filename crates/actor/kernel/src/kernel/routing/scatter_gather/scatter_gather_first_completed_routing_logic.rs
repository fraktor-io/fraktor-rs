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

use alloc::boxed::Box;
use core::time::Duration;

use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{scatter_gather::ScatterGatherRoutees, CustomRoutee, Routee, RoutingLogic};
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "scatter_gather_first_completed_routing_logic_test.rs"]
mod tests;

/// Asks all routees and pipes the first completed result to the original sender.
///
/// Mirrors `org.apache.pekko.routing.ScatterGatherFirstCompletedRoutingLogic`.
/// Use [`Router::route`](crate::kernel::routing::Router::route) with the actor
/// system's dead letters to supply the clock for a standalone router.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScatterGatherFirstCompletedRoutingLogic {
  within: Duration,
}

impl ScatterGatherFirstCompletedRoutingLogic {
  /// Creates a routing logic with the given time limit for each routee's ask.
  pub const fn new(within: Duration) -> Self {
    Self { within }
  }

  /// Returns the time limit for each routee's ask.
  pub const fn within(&self) -> Duration {
    self.within
  }
}

impl RoutingLogic for ScatterGatherFirstCompletedRoutingLogic {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    SelectedRoutee::Owned(Routee::Custom(Arc::from(
      Box::new(ScatterGatherRoutees::new(routees.to_vec(), self.within)) as Box<dyn CustomRoutee>
    )))
  }
}
