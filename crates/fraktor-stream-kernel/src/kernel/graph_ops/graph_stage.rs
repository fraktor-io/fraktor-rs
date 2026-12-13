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

//! Blueprint of a stage that a [`GraphDsl`](super::GraphDsl) can add (`GraphStage.scala:79-110`).

use alloc::vec::Vec;

use crate::kernel::stage::StageLogic;

/// A stage with a fixed number of ports whose logic is created once its connections are known.
pub trait GraphStage: Send + 'static {
  /// Typed port handles returned by [`GraphDsl::add`](super::GraphDsl::add).
  type Shape;

  /// Number of inlets.
  fn inlet_count(&self) -> usize;

  /// Number of outlets.
  fn outlet_count(&self) -> usize;

  /// Builds the shape of this stage added as stage `stage` of the builder.
  fn shape(&self, stage: usize) -> Self::Shape;

  /// Creates the stage logic for the given interpreter connection ids, in port order.
  fn create_logic(self, in_connections: Vec<usize>, out_connections: Vec<usize>) -> StageLogic
  where
    Self: Sized;
}
