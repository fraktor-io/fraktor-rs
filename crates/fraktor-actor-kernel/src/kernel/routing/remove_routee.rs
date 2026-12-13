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

//! Management message removing a routee from a router.

use crate::kernel::routing::Routee;

/// Instructs a router head to remove all entries matching `routee`.
///
/// Mirrors `org.apache.pekko.routing.RemoveRoutee`. If `routee` is a
/// [`Routee::ActorRef`], the router head unwatches it and sends
/// [`PoisonPill`](crate::kernel::actor::PoisonPill) only when it is a direct
/// child of the router. When removal leaves zero routees, the router stops
/// itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemoveRoutee {
  routee: Routee,
}

impl RemoveRoutee {
  /// Creates a `RemoveRoutee` command for `routee`.
  pub fn new(routee: Routee) -> Self {
    Self { routee }
  }

  /// Returns a reference to the routee to remove.
  pub fn routee(&self) -> &Routee {
    &self.routee
  }

  /// Consumes this command and returns the routee to remove.
  pub fn into_routee(self) -> Routee {
    self.routee
  }
}
