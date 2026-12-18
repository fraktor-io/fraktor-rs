// SPDX-License-Identifier: Apache-2.0

use alloc::collections::VecDeque;
use core::time::Duration;

use fraktor_actor_port::Transport;
use spin::Mutex;

struct QueueState<E> {
  items: VecDeque<E>,
  closed: bool,
}

/// In-memory `Transport` backed by `VecDeque` and `spin::Mutex`.
pub struct NoStdTransport<E> {
  state: Mutex<QueueState<E>>,
}

impl<E> NoStdTransport<E> {
  /// Creates an open, empty transport.
  #[must_use]
  pub fn new() -> Self {
    Self { state: Mutex::new(QueueState { items: VecDeque::new(), closed: false }) }
  }

  pub(super) fn is_closed(&self) -> bool {
    self.state.lock().closed
  }
}

impl<E> Default for NoStdTransport<E> {
  fn default() -> Self {
    Self::new()
  }
}

impl<E: Send> Transport<E> for NoStdTransport<E> {
  fn post(&self, item: E) {
    let mut guard = self.state.lock();
    if guard.closed {
      return;
    }
    guard.items.push_back(item);
  }

  fn poll(&self) -> Option<E> {
    self.state.lock().items.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<E> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.state.lock().items.is_empty()
  }

  fn close(&self) {
    self.state.lock().closed = true;
  }
}
