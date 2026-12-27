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

//! Routing logic that sends every message to all available routees.

use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::Routee;
use crate::kernel::routing::RoutingLogic;

/// Routing logic that selects all routees, or [`SelectedRoutee::None`] when empty.
///
/// Mirrors `org.apache.pekko.routing.BroadcastRoutingLogic`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BroadcastRoutingLogic;

impl BroadcastRoutingLogic {
  /// Creates a new `BroadcastRoutingLogic`.
  pub const fn new() -> Self {
    Self
  }
}

impl RoutingLogic for BroadcastRoutingLogic {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    if routees.is_empty() {
      SelectedRoutee::None
    } else {
      SelectedRoutee::Several(routees)
    }
  }
}
