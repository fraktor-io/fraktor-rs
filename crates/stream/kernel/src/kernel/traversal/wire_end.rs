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

//! One side of a wire that leaves an island.

/// Where a [`BoundaryWire`](super::boundary_wire::BoundaryWire) starts or ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WireEnd {
  /// A stage of `island`, at `connection` of its interpreter.
  Stage {
    /// Index of the island among those that an actor runs.
    island: usize,
    /// Connection of the interpreter of the island.
    connection: usize,
  },
  /// The source or sink module with this index among the atomic modules.
  Module(usize),
}
