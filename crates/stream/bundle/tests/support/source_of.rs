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

use std::marker::PhantomData;

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::GraphStage,
  operators::SourceStage,
  shape::Outlet,
  stage::{CreateContext, StageLogic},
};

/// Gives the port of `stage` the element type `T`.
pub(crate) struct SourceOf<S, T> {
  stage: S,
  _element: PhantomData<fn() -> T>,
}

impl<S, T> SourceOf<S, T> {
  pub(crate) const fn new(stage: S) -> Self {
    Self { stage, _element: PhantomData }
  }
}

impl<S: SourceStage, T: 'static> GraphStage for SourceOf<S, T> {
  type Shape = Outlet<T>;
  type Mat = S::Mat;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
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
    self.stage.create_logic_and_materialized_value(out_connections[0], cx)
  }
}
