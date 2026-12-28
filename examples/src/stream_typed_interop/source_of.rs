// SPDX-License-Identifier: Apache-2.0

//! A [`SourceStage`] as a stage of a graph.

use std::marker::PhantomData;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SourceStage,
  shape::Outlet,
  stage::{CreateContext, StageLogic},
};

/// Gives the port of `stage` the element type `T`, so that a graph can contain the stage.
pub(super) struct SourceOf<S, T> {
  stage: S,
  _element: PhantomData<fn() -> T>,
}

impl<S, T> SourceOf<S, T> {
  pub(super) const fn new(stage: S) -> Self {
    Self { stage, _element: PhantomData }
  }
}

impl<S: SourceStage, T: 'static> GraphStage for SourceOf<S, T> {
  type Shape = Outlet<T>;
  type Mat = S::Mat;

  fn initial_attributes(&self) -> Attributes {
    self.stage.initial_attributes()
  }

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
