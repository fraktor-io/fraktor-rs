// SPDX-License-Identifier: Apache-2.0

//! System shard boundary bridging [`EmbassyHost`](crate::EmbassyHost) and [`EmbassyWakeSignal`](crate::EmbassyWakeSignal).

use alloc::{boxed::Box, collections::VecDeque};
use core::time::Duration;
use spin::Mutex;

use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope, sync::Arc};
use fraktor_actor_port::WakeSignal;

use crate::{EmbassyHost, EmbassyWakeSignal};

#[derive(Default)]
struct Queue {
  envelopes: VecDeque<Envelope>,
  closed: bool,
}

/// [`ShardBoundary`] implementation backed by an [`EmbassyHost`] clock and an
/// [`EmbassyWakeSignal`].
pub struct EmbassyBoundary {
  host: Arc<dyn EmbassyHost>,
  signal: Arc<EmbassyWakeSignal>,
  queue: Mutex<Queue>,
}

impl EmbassyBoundary {
  /// Creates a shard boundary backed by `host` and `signal`.
  pub fn new(host: Arc<dyn EmbassyHost>, signal: Arc<EmbassyWakeSignal>) -> Self {
    Self { host, signal, queue: Mutex::new(Queue::default()) }
  }
}

impl ShardBoundary for EmbassyBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.host.now())
  }

  fn reentry_context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn post(&self, envelope: Envelope) {
    {
      let mut queue = self.queue.lock();
      if queue.closed {
        return;
      }
      queue.envelopes.push_back(envelope);
    }
    self.signal.notify();
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().envelopes.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().envelopes.is_empty()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::from(Box::new(SignalForward(Arc::clone(&self.signal))) as Box<dyn WakeSignal>))
  }

  fn close(&self) {
    self.queue.lock().closed = true;
    self.signal.notify();
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().closed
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
