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

//! Errors raised while wiring a GraphDSL builder (`Graph.scala:1711-1745,1944-1975`).

/// Reason a GraphDSL wiring or build step is rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphWiringError {
  /// The port is already wired (`Graph.scala:1711-1725`, `IllegalArgumentException`).
  AlreadyWired,
  /// No free port is left for automatic allocation (`Graph.scala:1962-1975`).
  NoFreePort,
  /// A port that is not exposed by the resulting shape is left unwired (`Graph.scala:1711-1745`).
  UnwiredPort,
  /// Attributes were set on chained port operations (`Graph.scala:1944-1951`).
  PortOpsAttributes,
  /// The builder was rejected by an earlier error and can no longer be used.
  BuilderRejected,
  /// A port refers to a stage or port index that does not exist in this builder.
  UnknownPort,
  /// A materialized-value handle belongs to a different builder.
  ForeignMatValue,
}
