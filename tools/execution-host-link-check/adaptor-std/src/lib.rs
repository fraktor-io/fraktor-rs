// SPDX-License-Identifier: Apache-2.0

//! The adaptor-std of the link check. It knows the port and nothing else:
//! not the kernel, and not the bundle.

use std::collections::VecDeque;
use std::sync::Mutex;

mod std_execution_host;

pub use std_execution_host::StdExecutionHost;

/// A queue of envelopes of any type, as the real `ChannelBoundary<E>`.
pub struct ChannelBoundary<E> {
  queue: Mutex<VecDeque<E>>,
}

impl<E> ChannelBoundary<E> {
  /// An empty channel.
  pub fn new() -> Self {
    Self { queue: Mutex::new(VecDeque::new()) }
  }

  /// Appends an envelope.
  pub fn post(&self, envelope: E) {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push_back(envelope);
  }

  /// Takes the oldest envelope.
  pub fn poll(&self) -> Option<E> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).pop_front()
  }
}

impl<E> Default for ChannelBoundary<E> {
  fn default() -> Self {
    Self::new()
  }
}
