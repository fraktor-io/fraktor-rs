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

//! Errors raised while wiring a GraphDSL builder (`Graph.scala:1711-1723,1814-1818,1829-1843,1944-1950`).

use core::{error::Error, fmt};

use super::PortName;

/// Reason a GraphDSL wiring or build step is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphWiringError {
  /// This port is already wired (`Graph.scala:1718-1721`, `IllegalArgumentException`).
  AlreadyWired(PortName),
  /// Every inlet of this fan-in stage is wired (`Graph.scala:1838-1843`).
  NoFreeInlet(&'static str),
  /// Every outlet of this fan-out stage is wired (`Graph.scala:1830-1835`).
  NoFreeOutlet(&'static str),
  /// A port that is not exposed by the resulting shape is left unwired (`Graph.scala:1814-1818`).
  UnwiredPort,
  /// Attributes were set on chained port operations (`Graph.scala:1944-1950`).
  PortOpsAttributes,
  /// A port refers to a stage or port index that does not exist in this builder.
  UnknownPort,
  /// A materialized-value handle belongs to a different builder.
  ForeignMatValue,
}

impl fmt::Display for GraphWiringError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::AlreadyWired(port) => write!(f, "[{port}] is already connected"),
      | Self::NoFreeInlet(stage) => write!(f, "no more inlets free on UniformFanInShape({stage})"),
      | Self::NoFreeOutlet(stage) => write!(f, "no more outlets free on UniformFanOutShape({stage})"),
      | Self::UnwiredPort => f.write_str("a port was not returned in the resulting shape and not connected"),
      | Self::PortOpsAttributes => f.write_str("Cannot set attributes on chained ops from a junction output port"),
      | Self::UnknownPort => f.write_str("the port does not exist in this builder"),
      | Self::ForeignMatValue => f.write_str("the materialized value belongs to another builder"),
    }
  }
}

impl Error for GraphWiringError {}
