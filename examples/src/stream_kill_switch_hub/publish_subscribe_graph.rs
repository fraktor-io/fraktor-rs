// SPDX-License-Identifier: Apache-2.0

//! A channel that producers and consumers join while it runs (`#pub-sub-1`).

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Sink, Source},
  error::StreamError,
  hub::{broadcast::BroadcastHub, merge::MergeHub},
  traversal::{Keep, NotUsed},
};

/// The sink that publishes to the channel and the source that subscribes to it.
type Channel<T> = (Sink<T, NotUsed>, Source<T, NotUsed>);

/// Connects a `MergeHub` to a `BroadcastHub`.
///
/// The graph materializes the sink that publishes to the channel and the source that subscribes to it.
///
/// # Errors
///
/// Returns an error when `per_producer_buffer_size` is zero, or unless `buffer_size` is a power of two
/// below 4096.
pub fn publish_subscribe_graph<T: Clone + Send + Sync + 'static>(
  per_producer_buffer_size: usize,
  buffer_size: usize,
) -> Result<RunnableGraph<Channel<T>>, StreamError> {
  let publishers = MergeHub::new(per_producer_buffer_size)?.source();
  Ok(publishers.to_mat(BroadcastHub::new(buffer_size)?.sink(), Keep::both))
}
