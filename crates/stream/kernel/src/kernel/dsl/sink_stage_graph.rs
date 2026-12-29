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

//! A [`SinkStage`] as a stage of a graph.

use alloc::vec::Vec;
use core::marker::PhantomData;

use fraktor_stream_domain::graph_ops::PortName;

use crate::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SinkStage,
  shape::Inlet,
  stage::{CreateContext, StageLogic},
};

/// Gives the inlet of `stage` the element type `In`.
pub(crate) struct SinkStageGraph<S, In> {
  stage: S,
  _element: PhantomData<fn(In)>,
}

impl<S, In> SinkStageGraph<S, In> {
  pub(crate) const fn new(stage: S) -> Self {
    Self { stage, _element: PhantomData }
  }
}

impl<S: SinkStage, In: 'static> GraphStage for SinkStageGraph<S, In> {
  type Mat = S::Mat;
  type Shape = Inlet<In>;

  fn initial_attributes(&self) -> Attributes {
    self.stage.initial_attributes()
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn inlet_name(&self, _port: usize) -> PortName {
    PortName::of_stage::<S>("in", 0, 1)
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.stage.create_logic_and_materialized_value(in_connections[0], cx)
  }
}
