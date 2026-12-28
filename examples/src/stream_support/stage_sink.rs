// SPDX-License-Identifier: Apache-2.0

//! Makes a [`SinkStage`] a stage of a graph.

use std::marker::PhantomData;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  graph_ops::GraphStage,
  operators::SinkStage,
  shape::Inlet,
  stage::{CreateContext, StageLogic},
};

/// Gives the inlet of the sink stage `S` the element type `T`, so that `Sink::from_graph` accepts it.
pub struct StageSink<S, T> {
  stage: S,
  _element: PhantomData<fn(T)>,
}

impl<S, T> StageSink<S, T> {
  /// Wraps `stage`, which must take elements of type `T`.
  #[must_use]
  pub const fn new(stage: S) -> Self {
    Self { stage, _element: PhantomData }
  }
}

impl<S: SinkStage, T: 'static> GraphStage for StageSink<S, T> {
  type Mat = S::Mat;
  type Shape = Inlet<T>;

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
