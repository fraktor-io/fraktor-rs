// SPDX-License-Identifier: Apache-2.0

//! A consumer whose producers attach while it runs (`#merge-hub`).

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Sink},
  error::StreamError,
  hub::merge::MergeHub,
  traversal::NotUsed,
};

/// Attaches a `MergeHub` source to `consumer`.
///
/// The graph materializes a sink. Each run of a source with that sink adds one more producer.
///
/// # Errors
///
/// Returns an error when `per_producer_buffer_size` is zero.
pub fn merge_hub_graph<T: Send + 'static, M: Send + 'static>(
  per_producer_buffer_size: usize,
  consumer: Sink<T, M>,
) -> Result<RunnableGraph<Sink<T, NotUsed>>, StreamError> {
  Ok(MergeHub::new(per_producer_buffer_size)?.source().to(consumer))
}
