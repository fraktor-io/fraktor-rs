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

//! Management message adding a routee to a router.

use crate::kernel::routing::Routee;

/// Instructs a router head to append `routee` to its routee list.
///
/// Mirrors `org.apache.pekko.routing.AddRoutee`. If `routee` is a
/// [`Routee::ActorRef`], the router head watches it; [`Routee::ActorSelection`]
/// is not watched. Duplicate entries are preserved without deduplication.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AddRoutee {
  routee: Routee,
}

impl AddRoutee {
  /// Creates an `AddRoutee` command for `routee`.
  pub fn new(routee: Routee) -> Self {
    Self { routee }
  }

  /// Returns a reference to the routee to add.
  pub fn routee(&self) -> &Routee {
    &self.routee
  }

  /// Consumes this command and returns the routee to add.
  pub fn into_routee(self) -> Routee {
    self.routee
  }
}
