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

use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  stage::{CreateContext, StageLogic},
};

/// A reusable stage blueprint with a fixed number of ports whose logic and materialized value are
/// created fresh on every materialization (`GraphStageWithMaterializedValue`).
pub trait GraphStage: Send + Sync + 'static {
  /// Typed port handles returned by [`GraphDsl::add`](super::GraphDsl::add).
  type Shape;

  /// Value materialized alongside each [`StageLogic`]; use
  /// [`NotUsed`](crate::kernel::traversal::NotUsed) when the stage materializes no value.
  type Mat: Send + 'static;

  /// Default attributes of this stage (`GraphStage.initialAttributes`, `GraphStage.scala:73`).
  fn initial_attributes(&self) -> Attributes {
    Attributes::none()
  }

  /// Returns `true` when this stage is a type-preserving fan-out whose single-sink bypass is safe
  /// (`TypePreservingFanOut`, `TypePreservingFanOut.scala:44`).
  ///
  /// Only [`Broadcast`](super::junction::Broadcast) and [`Balance`](super::junction::Balance) return
  /// `true`; [`Partition`](super::junction::Partition) and wrapped fragments return `false`.
  fn is_type_preserving_fan_out(&self) -> bool {
    false
  }

  /// Number of inlets.
  fn inlet_count(&self) -> usize;

  /// Number of outlets.
  fn outlet_count(&self) -> usize;

  /// Returns the name of inlet `port`, which wiring errors show (`Shape.scala:89`).
  fn inlet_name(&self, port: usize) -> PortName {
    PortName::of_stage::<Self>("in", port, self.inlet_count())
  }

  /// Returns the name of outlet `port`, which wiring errors show (`Shape.scala:131`).
  fn outlet_name(&self, port: usize) -> PortName {
    PortName::of_stage::<Self>("out", port, self.outlet_count())
  }

  /// Builds the shape of this stage added as stage `stage` of the builder.
  fn shape(&self, stage: usize) -> Self::Shape;

  /// Creates fresh stage logic and materialized value for the given interpreter connection ids.
  ///
  /// # Errors
  ///
  /// Returns [`StreamError`] if the stage cannot be materialized in `cx`.
  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError>;
}
