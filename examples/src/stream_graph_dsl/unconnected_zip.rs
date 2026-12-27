// SPDX-License-Identifier: Apache-2.0

//! A graph that cannot be built, because an outlet leads nowhere (`#simple-graph`).

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Source},
  error::StreamError,
  graph_ops::{zip_unzip::Zip, GraphDsl},
  traversal::NotUsed,
};

/// Connects two sources to a `Zip` and leaves the outlet of the `Zip` open.
///
/// # Errors
///
/// Always returns an error: a closed graph has no open port.
pub fn unconnected_zip() -> Result<RunnableGraph<NotUsed>, StreamError> {
  let mut builder = GraphDsl::new();
  let wire = |b: &mut GraphDsl| {
    let (source1, mat1) = Source::from_vec((1..=10).collect()).graph().add_to(b)?;
    let (source2, mat2) = Source::from_vec((1..=10).collect()).graph().add_to(b)?;
    b.discard(mat1)?;
    b.discard(mat2)?;
    let zip = b.add(Zip::<i32, i32>::new());
    b.from(source1).to(zip.in0())?;
    b.from(source2).to(zip.in1())
  };
  wire(&mut builder)
    .and_then(|()| builder.build_closed())
    .map(RunnableGraph::from_graph)
    .map_err(|error| StreamError::from_message(format!("{error:?}")))
}
