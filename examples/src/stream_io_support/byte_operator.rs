// SPDX-License-Identifier: Apache-2.0

//! A `Flow[ByteString, ByteString]` over the operators of `Framing` and `Compression`.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  dsl::Flow,
  error::StreamError,
  graph_ops::GraphFlow,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

/// Declares the element types of an operator that `Framing` or `Compression` returns, so that it can
/// be a step of a typed [`Flow`].
pub struct ByteOperator(Arc<dyn FlowStage<Mat = NotUsed>>);

impl ByteOperator {
  /// Turns `stage`, which takes and emits [`ByteString`]s, into a [`Flow`].
  #[must_use]
  pub fn flow(stage: Arc<dyn FlowStage<Mat = NotUsed>>) -> Flow<ByteString, ByteString, NotUsed> {
    Flow::from_graph(GraphFlow::from_flow_stage(Self(stage)))
  }
}

impl TypedFlowStage for ByteOperator {
  type In = ByteString;
  type Out = ByteString;
}

impl FlowStage for ByteOperator {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}
