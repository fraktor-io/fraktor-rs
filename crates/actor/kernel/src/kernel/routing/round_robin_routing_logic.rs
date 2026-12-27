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

//! Routing logic that distributes messages in cyclic round-robin order.

use portable_atomic::Ordering;

use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::Routee;
use crate::kernel::routing::RoutingLogic;
use crate::kernel::sync::SharedU64;

/// Routing logic that cycles through routees using an atomic counter.
///
/// Mirrors `org.apache.pekko.routing.RoundRobinRoutingLogic`. Using an unsigned
/// 64-bit counter avoids signed-overflow sign correction while preserving the
/// modulo-cyclic order.
#[derive(Debug)]
pub struct RoundRobinRoutingLogic {
  next: SharedU64,
}

impl RoundRobinRoutingLogic {
  /// Creates a new `RoundRobinRoutingLogic` starting at index zero.
  pub const fn new() -> Self {
    Self { next: SharedU64::new(0) }
  }
}

impl Default for RoundRobinRoutingLogic {
  fn default() -> Self {
    Self::new()
  }
}

impl RoutingLogic for RoundRobinRoutingLogic {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() {
      SelectedRoutee::None
    } else {
      let index = (self.next.fetch_add(1, Ordering::Relaxed) % (routees.len() as u64)) as usize;
      SelectedRoutee::One(&routees[index])
    }
  }
}
