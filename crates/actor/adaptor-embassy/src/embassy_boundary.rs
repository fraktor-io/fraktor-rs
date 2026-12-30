// SPDX-License-Identifier: Apache-2.0

//! System shard boundary bridging [`EmbassyHost`](crate::EmbassyHost) and [`EmbassyWakeSignal`](crate::EmbassyWakeSignal).

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, sync::Arc};
use fraktor_actor_port::WakeSignal;

use crate::{EmbassyHost, EmbassyWakeSignal};

/// [`ShardBoundary`] implementation backed by an [`EmbassyHost`] clock and an
/// [`EmbassyWakeSignal`].
///
/// It carries no messages. The bounded mailbox of an actor takes those.
pub struct EmbassyBoundary {
  host: Arc<dyn EmbassyHost>,
  signal: Arc<EmbassyWakeSignal>,
}

impl EmbassyBoundary {
  /// Creates a shard boundary backed by `host` and `signal`.
  pub fn new(host: Arc<dyn EmbassyHost>, signal: Arc<EmbassyWakeSignal>) -> Self {
    Self { host, signal }
  }
}

impl ShardBoundary for EmbassyBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.host.now())
  }

  /// Defers execution-context identity to `ExecutionHost::context_id()` so a
  /// board provider returning `None` for a preempting interrupt is never
  /// overridden into same-context re-entry.
  fn reentry_context_id(&self) -> Option<usize> {
    None
  }

  /// The one executor of the host brings the end of the system about, so a caller that
  /// waited for it would wait for itself.
  fn may_block_caller(&self) -> bool {
    false
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::from(Box::new(SignalForward(Arc::clone(&self.signal))) as Box<dyn WakeSignal>))
  }

  fn close(&self) {
    self.signal.notify();
  }
}

struct SignalForward(Arc<EmbassyWakeSignal>);

impl WakeSignal for SignalForward {
  fn notify(&self) {
    self.0.notify();
  }

  fn wait(&self, max: Duration) -> bool {
    self.0.wait(max)
  }
}
