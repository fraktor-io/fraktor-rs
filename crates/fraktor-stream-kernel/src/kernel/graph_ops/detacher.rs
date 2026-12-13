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

//! One-element detaching buffer as a GraphDSL stage (`GraphStages.scala:94-131`).

use alloc::vec::Vec;
use core::marker::PhantomData;

use super::{FlowShape, GraphStage, Inlet, Outlet};
use crate::kernel::{
  error::StreamError,
  fusing::DetacherLogic,
  shape::{InletId, OutletId},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Stage that pulls its upstream eagerly and holds one element (`GraphStages.detacher`).
pub struct Detacher<T> {
  _marker: PhantomData<fn() -> T>,
}

impl<T> Detacher<T> {
  /// Creates a detacher.
  #[must_use]
  pub const fn new() -> Self {
    Self { _marker: PhantomData }
  }
}

impl<T> Default for Detacher<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T: Send + 'static> GraphStage for Detacher<T> {
  type Shape = FlowShape<T, T>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    1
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
    let logic = DetacherLogic::<T>::new(InletId::new(0), OutletId::new(0));
    let mut stage = logic.build_stage_logic(in_connections[0], out_connections[0]);
    stage.set_label("Detacher");
    stage.set_cancellation_strategy(cx.inherited().effective_cancellation_strategy());
    Ok((stage, NotUsed))
  }
}
