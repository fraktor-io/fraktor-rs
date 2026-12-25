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

//! Place of one atomic module in the islands of its traversal.

use alloc::vec::Vec;

/// The island of an atomic module, its index among the logics of that island, and the ids of the
/// connections of its ports. A source or sink module has no island that an actor runs.
pub(crate) struct AtomicWiring {
  pub(crate) island: Option<usize>,
  pub(crate) stage_id: usize,
  pub(crate) in_connections: Vec<usize>,
  pub(crate) out_connections: Vec<usize>,
}

impl AtomicWiring {
  /// The place of a source or sink module, whose port has no connection in an interpreter.
  pub(crate) const fn module() -> Self {
    Self { island: None, stage_id: 0, in_connections: Vec::new(), out_connections: Vec::new() }
  }
}
