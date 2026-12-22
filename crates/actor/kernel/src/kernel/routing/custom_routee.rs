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

//! A destination written by the user of a router.

use core::fmt;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// A destination a user's routing logic selects, beyond the built-in
/// kinds of [`Routee`](crate::kernel::routing::Routee).
///
/// Mirrors a user implementation of `org.apache.pekko.routing.Routee`.
/// The original's trait is open; the port's `Routee` is an enum and
/// carries a user destination in
/// [`Routee::Custom`](crate::kernel::routing::Routee::Custom). Two user
/// destinations are equal when they are the same object.
use core::ptr;
pub trait CustomRoutee: Send + Sync {
  /// Delivers `message` from `sender`.
  ///
  /// Mirrors `Routee.send`. The router calls it after releasing its
  /// own lock.
  fn send(&self, message: Message, sender: ActorRef);

  /// Delivers `message` from `sender`, with the router's `dead_letters`
  /// available when the destination needs the routing system's clock or
  /// dead-letter sink.
  ///
  /// The default implementation ignores `dead_letters` and delegates to
  /// [`send`](Self::send).
  fn send_with_dead_letters(&self, message: Message, sender: ActorRef, _dead_letters: &ActorRef) {
    self.send(message, sender);
  }
}

impl PartialEq for dyn CustomRoutee {
  fn eq(&self, other: &Self) -> bool {
    ptr::addr_eq(self, other)
  }
}

impl Eq for dyn CustomRoutee {}

impl fmt::Debug for dyn CustomRoutee {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "CustomRoutee({:p})", self)
  }
}
