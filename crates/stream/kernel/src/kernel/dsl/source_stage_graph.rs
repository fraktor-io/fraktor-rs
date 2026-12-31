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

//! A [`SourceStage`] as a stage of a graph.

use alloc::vec::Vec;
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SourceStage,
  shape::Outlet,
  stage::{CreateContext, StageLogic},
};

/// Gives the outlet of `stage` the element type `Out`.
pub(crate) struct SourceStageGraph<S, Out> {
  label: &'static str,
  outlet: PortName,
  stage: S,
  _element: PhantomData<fn() -> Out>,
}

impl<S, Out> SourceStageGraph<S, Out> {
  pub(crate) const fn new(label: &'static str, outlet: PortName, stage: S) -> Self {
    Self { label, outlet, stage, _element: PhantomData }
  }

  pub(crate) const fn stage(&self) -> &S {
    &self.stage
  }
}

impl<S: SourceStage, Out: 'static> GraphStage for SourceStageGraph<S, Out> {
  type Mat = S::Mat;
  type Shape = Outlet<Out>;

  fn initial_attributes(&self) -> Attributes {
    self.stage.initial_attributes()
  }

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn outlet_name(&self, _port: usize) -> PortName {
    self.outlet
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let (mut logic, mat) = self.stage.create_logic_and_materialized_value(out_connections[0], cx)?;
    logic.set_label(self.label);
    Ok((logic, mat))
  }
}
