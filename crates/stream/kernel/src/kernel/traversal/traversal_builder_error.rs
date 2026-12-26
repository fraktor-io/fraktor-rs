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

//! The refusal of an unfinished traversal builder.

use core::{error::Error, fmt};

/// Why a [`TraversalBuilder`](super::TraversalBuilder) gives no traversal yet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraversalBuilderError {
  /// Some output ports are not wired (`TraversalBuilder.scala:849`).
  UnwiredOutputs {
    /// The number of output ports that are not wired.
    count: usize,
  },
  /// The builder was not completed (`TraversalBuilder.scala:541`).
  Incomplete,
}

impl fmt::Display for TraversalBuilderError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::UnwiredOutputs { count } => {
        write!(f, "Traversal cannot be acquired until all output ports have been wired ({count} left)")
      },
      | Self::Incomplete => f.write_str("Traversal can be only acquired from a completed builder"),
    }
  }
}

impl Error for TraversalBuilderError {}
