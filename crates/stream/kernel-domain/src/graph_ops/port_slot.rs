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

//! Wiring state of a single GraphDSL port (`Graph.scala:1711-1745`).

use super::GraphWiringError;

/// Whether a port of a GraphDSL builder is wired and whether the resulting shape exposes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PortSlot {
  /// The port is connected to exactly one opposite port.
  pub wired: bool,
  /// The port is part of the shape returned from the builder.
  pub exposed: bool,
}

impl PortSlot {
  /// Creates an unwired, unexposed port.
  #[must_use]
  pub const fn new() -> Self {
    Self { wired: false, exposed: false }
  }

  /// Wires the port, rejecting a second wiring (`Graph.scala:1711-1725`).
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::AlreadyWired`] when the port is already wired.
  pub const fn wire(self) -> Result<Self, GraphWiringError> {
    if self.wired {
      Err(GraphWiringError::AlreadyWired)
    } else {
      Ok(Self { wired: true, exposed: self.exposed })
    }
  }

  /// Marks the port as exposed by the resulting shape.
  #[must_use]
  pub const fn expose(self) -> Self {
    Self { wired: self.wired, exposed: true }
  }

  /// Returns `true` when the port is acceptable in a built graph: wired inside the graph, or
  /// exposed and still open; an exposed port must not be wired (`Graph.scala:1711-1745`,
  /// `Flow.scala:514`).
  #[must_use]
  pub const fn is_settled(self) -> bool {
    self.wired != self.exposed
  }
}

impl Default for PortSlot {
  fn default() -> Self {
    Self::new()
  }
}
