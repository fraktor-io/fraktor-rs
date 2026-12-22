// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Element types declared by a linear operator (`GraphStage[FlowShape[In, Out]]`).

use super::FlowStage;

/// A [`FlowStage`] that declares the element types it accepts and emits.
///
/// The declaration lets [`GraphFlow::from_flow_stage`] derive the flow's element types from the
/// stage. It is made where the stage is defined: [`FlowStage::create_logic_and_materialized_value`]
/// receives only port connections, so the compiler does not check that the stage logic grabs `In`
/// and pushes `Out`.
///
/// [`GraphFlow::from_flow_stage`]: crate::kernel::graph_ops::GraphFlow::from_flow_stage
pub trait TypedFlowStage: FlowStage {
  /// The element type taken from the inlet.
  type In;
  /// The element type pushed to the outlet.
  type Out;
}
