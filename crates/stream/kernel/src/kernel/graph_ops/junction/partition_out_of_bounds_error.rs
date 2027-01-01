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

//! `PartitionOutOfBoundsException` (`Graph.scala:845`).

use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

/// The partitioner returned an index outside `[0, output_ports)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionOutOfBoundsError {
  index: i64,
  output_ports: usize,
  input_type: &'static str,
}

impl PartitionOutOfBoundsError {
  /// Creates the error for partitioner result `index` of an element of type `input_type` in a
  /// partition with `output_ports` outputs.
  #[must_use]
  pub const fn new(index: i64, output_ports: usize, input_type: &'static str) -> Self {
    Self { index, output_ports, input_type }
  }

  /// Returns the rejected partitioner result.
  #[must_use]
  pub const fn index(&self) -> i64 {
    self.index
  }
}

impl fmt::Display for PartitionOutOfBoundsError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "partitioner must return an index in the range [0,{}]. returned: [{}] for input [{}].",
      self.output_ports.saturating_sub(1),
      self.index,
      self.input_type
    )
  }
}

impl Error for PartitionOutOfBoundsError {}

/// The original mixes in `NoStackTrace` (`Graph.scala:844`).
impl NoStackTrace for PartitionOutOfBoundsError {}
