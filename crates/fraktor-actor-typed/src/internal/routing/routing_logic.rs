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

//! The strategy a router selects its routee with.

use alloc::vec::Vec;

use crate::actor_ref::ActorRef;

/// Selects the routee of each message, and follows the set of routees.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.routing.RoutingLogic`
/// (`RoutingLogic.scala:24-44`). A logic is kept in one router behavior and
/// is not shared.
pub trait RoutingLogic<T>: Send {
  /// Selects the routee of `message`.
  ///
  /// The router calls it only after [`Self::routees_updated`] gave it at
  /// least one routee.
  fn select_routee(&mut self, message: &T) -> ActorRef<T>;

  /// Replaces the routees with `new_routees`, a set without duplicates.
  ///
  /// The router calls it once before the first selection and again every time
  /// the set of routees changes. A pool stops instead of passing no routees.
  fn routees_updated(&mut self, new_routees: Vec<ActorRef<T>>);
}
