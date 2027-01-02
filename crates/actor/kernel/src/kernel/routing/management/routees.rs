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

//! Reply carrying the current list of routees of a router.

use alloc::vec::Vec;

use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::routing::Routee;

/// Reply to [`GetRoutees`](crate::kernel::routing::management::GetRoutees) carrying a
/// snapshot of the router's current [`Routee`] entries.
///
/// Mirrors `org.apache.pekko.routing.Routees`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Routees {
  routees: DropOneByOne<Vec<Routee>>,
}

impl Routees {
  /// Creates a `Routees` reply containing `routees`.
  pub fn new(routees: Vec<Routee>) -> Self {
    Self { routees: DropOneByOne(routees) }
  }

  /// Returns a slice of the contained routees.
  pub fn routees(&self) -> &[Routee] {
    &self.routees
  }

  /// Consumes this reply and returns the underlying vector of routees.
  pub fn into_routees(self) -> Vec<Routee> {
    self.routees.into_inner()
  }
}
