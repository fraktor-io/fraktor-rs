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

//! Strategy trait for choosing a destination routee for an incoming message.

use crate::kernel::message::Message;
use crate::kernel::routing::Routee;

/// Picks the target [`Routee`] for a message from the available slice of routees.
///
/// Mirrors `org.apache.pekko.routing.RoutingLogic`.
pub trait RoutingLogic: Send + Sync {
  /// Selects the [`Routee`] that should receive `message`.
  ///
  /// A selection of [`Routee::NoRoutee`] lets the router forward the message
  /// to dead letters.
  fn select(&self, message: &Message, routees: &[Routee]) -> Routee;
}
