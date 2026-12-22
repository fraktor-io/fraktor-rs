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

//! Bounds check of a `Partition` partitioner result (`Graph.scala:873-890`).

/// Where a `Partition` sends an element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionTarget {
  /// The element goes to the output with this index.
  Route(i64),
  /// The partitioner result is outside `[0, output_ports)` (`PartitionOutOfBoundsException`).
  OutOfBounds,
}

impl PartitionTarget {
  /// Classifies partitioner result `index` against `output_ports` (`Graph.scala:876-880`).
  #[must_use]
  pub const fn classify(index: i64, output_ports: i64) -> Self {
    if index < 0 || index >= output_ports {
      Self::OutOfBounds
    } else {
      Self::Route(index)
    }
  }
}
