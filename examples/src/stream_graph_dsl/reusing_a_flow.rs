// SPDX-License-Identifier: Apache-2.0

//! One flow used twice in a graph with two sinks (`#graph-dsl-reusing-a-flow`).

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{junction::Broadcast, GraphDsl, TypedFlow},
  operators::MapStage,
};

/// Broadcasts a single `1` through two copies of the same doubling flow, one for each sink, and
/// materializes the values of both sinks.
///
/// # Errors
///
/// Returns an error when the junction rejects its number of ports or the graph is wired incorrectly.
pub fn reusing_a_flow<A: Send + 'static, B: Send + 'static>(
  top: &Sink<i32, A>,
  bottom: &Sink<i32, B>,
) -> Result<RunnableGraph<(A, B)>, StreamError> {
  let broadcast = Broadcast::<i32>::new(2, false).map_err(StreamError::from_error)?;
  let shared_doubler = TypedFlow::new(MapStage::new(|element: i32| element * 2));

  let mut builder = GraphDsl::new();
  let wire = |b: &mut GraphDsl| {
    let (top, top_mat) = top.graph().add_to(b)?;
    let (bottom, bottom_mat) = bottom.graph().add_to(b)?;
    let (input, input_mat) = Source::single(1).graph().add_to(b)?;
    b.discard(input_mat)?;
    let broadcast = b.add(broadcast);
    let to_top = b.add(shared_doubler.clone());
    let to_bottom = b.add(shared_doubler);

    b.from(input).to(broadcast.inlet())?;
    b.from(broadcast.out(0)).via(&to_top)?.to(top)?;
    b.from(broadcast.out(1)).via(&to_bottom)?.to(bottom)?;
    b.combine(top_mat, bottom_mat, |top, bottom| (top, bottom))
  };
  wire(&mut builder)
    .and_then(|mat| builder.build(mat))
    .map(RunnableGraph::from_graph)
    .map_err(|error| StreamError::from_message(format!("{error:?}")))
}
