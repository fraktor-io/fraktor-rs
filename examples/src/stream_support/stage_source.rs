// SPDX-License-Identifier: Apache-2.0

//! Makes a [`SourceStage`] a stage of a graph.

use std::marker::PhantomData;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SourceStage,
  shape::Outlet,
  stage::{CreateContext, StageLogic},
};

/// Gives the outlet of the source stage `S` the element type `T`, so that `Source::from_graph` accepts it.
pub struct StageSource<S, T> {
  stage: S,
  _element: PhantomData<fn() -> T>,
}

impl<S, T> StageSource<S, T> {
  /// Wraps `stage`, which must emit elements of type `T`.
  #[must_use]
  pub const fn new(stage: S) -> Self {
    Self { stage, _element: PhantomData }
  }
}

impl<S: SourceStage, T: 'static> GraphStage for StageSource<S, T> {
  type Mat = S::Mat;
  type Shape = Outlet<T>;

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
