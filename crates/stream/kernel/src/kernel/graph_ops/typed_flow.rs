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

//! Typed adapter embedding a [`TypedFlowStage`] into [`GraphDsl`](super::GraphDsl).

use alloc::vec::Vec;
use core::any::type_name;

use super::{GraphStage, StageRef};
use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::TypedFlowStage,
  shape::{FlowShape, Inlet, Outlet},
  stage::{CreateContext, StageLogic},
};

/// Embeds a [`TypedFlowStage`] as a reusable [`GraphStage`] whose [`FlowShape`] and materialized
/// value type are derived directly from `S`.
pub struct TypedFlow<S: TypedFlowStage> {
  stage: StageRef<S>,
  attributes: Attributes,
}

impl<S: TypedFlowStage> Clone for TypedFlow<S> {
  fn clone(&self) -> Self {
    Self { stage: self.stage.clone(), attributes: self.attributes.clone() }
  }
}

impl<S: TypedFlowStage> TypedFlow<S> {
  /// Wraps `stage` as a reusable [`GraphStage`].
  #[must_use]
  pub fn new(stage: impl Into<StageRef<S>>) -> Self {
    Self { stage: stage.into(), attributes: Attributes::none() }
  }

  /// Appends attributes to this stage wrapper.
  #[must_use]
  pub fn with_attributes(mut self, attributes: Attributes) -> Self {
    self.attributes = self.attributes.and(&attributes);
    self
  }
}

impl<S: TypedFlowStage> GraphStage for TypedFlow<S> {
  type Shape = FlowShape<S::In, S::Out>;
  type Mat = S::Mat;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn inlet_name(&self, _port: usize) -> PortName {
    PortName::of_stage::<S>("in", 0, 1)
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    PortName::of_stage::<S>("out", 0, 1)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0))
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let effective = cx.inherited().and(&self.attributes);
    let inner_cx = cx.with_inherited(&effective);
    let (mut logic, mat) =
      self.stage.create_logic_and_materialized_value(in_connections[0], out_connections[0], &inner_cx)?;
    logic.complete_with(type_name::<S>(), &effective);
    Ok((logic, mat))
  }
}
