// SPDX-License-Identifier: Apache-2.0

//! Fan-out and fan-in (`#simple-graph-dsl`).

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{
    junction::{Broadcast, Merge},
    GraphDsl, TypedFlow,
  },
  operators::MapStage,
};

/// Builds the graph below and materializes the value of `out`.
///
/// ```text
/// in ~> f1 ~> bcast ~> f2 ~> merge ~> f3 ~> out
///             bcast ~> f4 ~> merge
/// ```
///
/// `in` gives 1 to 10 and each flow adds 10, so `out` receives each of 31 to 40 twice.
///
/// # Errors
///
/// Returns an error when a junction rejects its number of ports or the graph is wired incorrectly.
pub fn simple_graph<M: Send + 'static>(out: &Sink<i32, M>) -> Result<RunnableGraph<M>, StreamError> {
  let broadcast = Broadcast::<i32>::new(2, false).map_err(StreamError::from_error)?;
  let merge = Merge::<i32>::new(2, false).map_err(StreamError::from_error)?;
  let add_ten = TypedFlow::new(MapStage::new(|element: i32| element + 10));

  let mut builder = GraphDsl::new();
  let wire = |b: &mut GraphDsl| {
    let (input, input_mat) = Source::from_vec((1..=10).collect()).graph().add_to(b)?;
    b.discard(input_mat)?;
    let (output, output_mat) = out.graph().add_to(b)?;
    let bcast = b.add(broadcast);
    let merge = b.add(merge);
    let [f1, f2, f3, f4] = [(); 4].map(|()| b.add(add_ten.clone()));

    b.from(input).via(&f1)?.to(bcast.inlet())?;
    b.from(bcast.out(0)).via(&f2)?.to_fan_in(&merge)?;
    b.from(bcast.out(1)).via(&f4)?.to_fan_in(&merge)?;
    b.from(merge.outlet()).via(&f3)?.to(output)?;
    Ok(output_mat)
  };
  wire(&mut builder)
    .and_then(|mat| builder.build(mat))
    .map(RunnableGraph::from_graph)
    .map_err(|error| StreamError::from_message(format!("{error:?}")))
}
