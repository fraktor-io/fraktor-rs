// SPDX-License-Identifier: Apache-2.0

//! A producer whose consumers attach while it runs (`#broadcast-hub`).

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Source},
  error::StreamError,
  hub::broadcast::BroadcastHub,
  traversal::{Keep, NotUsed},
};

/// Attaches a `BroadcastHub` sink to `producer`.
///
/// The graph materializes a source. Each run of that source adds one more consumer, and every consumer
/// receives every element. `buffer_size` limits how far the producer gets ahead of the slowest one.
///
/// # Errors
///
/// Returns an error unless `buffer_size` is a power of two below 4096.
pub fn broadcast_hub_graph<T: Clone + Send + Sync + 'static, M: Send + 'static>(
  producer: Source<T, M>,
  buffer_size: usize,
) -> Result<RunnableGraph<Source<T, NotUsed>>, StreamError> {
  Ok(producer.to_mat(BroadcastHub::new(buffer_size)?.sink(), Keep::right))
}
