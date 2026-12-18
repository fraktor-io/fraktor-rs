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

//! Ring entry pairing a [`Routee`] with its canonical path representation.

use core::fmt;

use crate::kernel::routing::Routee;

/// Wraps a [`Routee`] for placement in [`ConsistentHash`](crate::kernel::routing::ConsistentHash).
///
/// Mirrors `org.apache.pekko.routing.ConsistentRoutee`
/// (`ConsistentHashing.scala:446-460`).
#[derive(Clone, Debug)]
pub(crate) struct ConsistentRoutee {
  routee: Routee,
}

impl ConsistentRoutee {
  pub(crate) fn new(routee: Routee) -> Self {
    Self { routee }
  }

  pub(crate) fn routee(&self) -> &Routee {
    &self.routee
  }
}

impl fmt::Display for ConsistentRoutee {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.routee {
      | Routee::ActorRef(actor_ref) => write!(formatter, "{}", actor_ref.path()),
      | Routee::ActorSelection(selection) => write!(formatter, "{}", selection.to_serialization_format()),
      | other => write!(formatter, "{other:?}"),
    }
  }
}
