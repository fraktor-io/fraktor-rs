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

//! Pure port bounds validation for GraphDSL wiring (`Graph.scala:1711-1745`).

use super::GraphWiringError;

/// Validates that a `(stage, port)` address lies within the builder's stage and port bounds.
pub struct PortBounds;

impl PortBounds {
  /// Returns `Ok(())` when `stage < stage_count` and `port < port_count`, otherwise
  /// [`GraphWiringError::UnknownPort`].
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::UnknownPort`] if `stage >= stage_count` or `port >= port_count`.
  pub const fn check(stage: usize, port: usize, stage_count: usize, port_count: usize) -> Result<(), GraphWiringError> {
    if stage < stage_count && port < port_count {
      Ok(())
    } else {
      Err(GraphWiringError::UnknownPort)
    }
  }
}
