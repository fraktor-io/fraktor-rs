// SPDX-License-Identifier: Apache-2.0

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope};
use fraktor_actor_port::{Transport, WakeSignal};

use super::{no_std_transport::NoStdTransport, no_std_wake_signal::NoStdWakeSignal, sync::Arc};

/// Single-context `ShardBoundary` for `no_std` targets.
pub struct NoStdBoundary {
  transport: NoStdTransport<Envelope>,
  wake_signal: Arc<dyn WakeSignal>,
}

impl NoStdBoundary {
  /// Creates a new `no_std` boundary with its own in-memory transport.
  #[must_use]
  pub fn new() -> Self {
    let transport = NoStdTransport::new();
    let wake_signal: Arc<dyn WakeSignal> = Arc::from(Box::new(NoStdWakeSignal::new()) as Box<dyn WakeSignal>);
    Self { transport, wake_signal }
  }
}

impl Default for NoStdBoundary {
  fn default() -> Self {
    Self::new()
  }
}

impl ShardBoundary for NoStdBoundary {
  fn reentry_context_id(&self) -> Option<usize> {
    Some(0)
  }

  fn post(&self, envelope: Envelope) {
    self.transport.post(envelope);
    self.wake_signal.notify();
  }

  fn poll(&self) -> Option<Envelope> {
    self.transport.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.transport.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.transport.has_pending()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::clone(&self.wake_signal))
  }

  fn close(&self) {
    self.transport.close();
    self.wake_signal.notify();
  }

  fn is_closed(&self) -> bool {
    self.transport.is_closed()
  }
}
