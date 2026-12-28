// SPDX-License-Identifier: Apache-2.0

//! A [`SinkStage`] as a stage of a graph.

use std::marker::PhantomData;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SinkStage,
  shape::Inlet,
  stage::{CreateContext, StageLogic},
};

/// Gives the port of `stage` the element type `T`, so that a graph can contain the stage.
pub(super) struct SinkOf<S, T> {
  stage: S,
  _element: PhantomData<fn() -> T>,
}

impl<S, T> SinkOf<S, T> {
  pub(super) const fn new(stage: S) -> Self {
    Self { stage, _element: PhantomData }
  }
}

impl<S: SinkStage, T: 'static> GraphStage for SinkOf<S, T> {
  type Shape = Inlet<T>;
  type Mat = S::Mat;

  fn initial_attributes(&self) -> Attributes {
    self.stage.initial_attributes()
  }

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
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
