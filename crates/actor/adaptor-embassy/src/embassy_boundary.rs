// SPDX-License-Identifier: Apache-2.0

//! System shard boundary bridging [`EmbassyHost`](crate::EmbassyHost) and [`EmbassyWakeSignal`](crate::EmbassyWakeSignal).

use alloc::{boxed::Box, collections::VecDeque};
use core::{cell::RefCell, time::Duration};

use critical_section::Mutex;
use fraktor_actor_kernel::kernel::{executor::ShardBoundary, message::Envelope, sync::Arc};
use fraktor_actor_port::WakeSignal;

use crate::{EmbassyHost, EmbassyProfile, EmbassyWakeSignal};

const DEFAULT_BOUNDARY_CAPACITY: usize = 64;

struct Queue {
  envelopes: VecDeque<Envelope>,
  capacity: usize,
  dropped_envelopes: u64,
  closed: bool,
}

impl Queue {
  fn with_capacity(capacity: usize) -> Self {
    let capacity = capacity.max(1);
    Self { envelopes: VecDeque::with_capacity(capacity), capacity, dropped_envelopes: 0, closed: false }
  }
}

/// Bounded [`ShardBoundary`] implementation backed by an [`EmbassyHost`] clock
/// and an [`EmbassyWakeSignal`].
///
/// Queue operations synchronize through a critical section so interrupt
/// handlers can safely post envelopes without spinning on a lock held by a
/// preempted task. Envelopes that arrive while the queue is full are rejected
/// outside the critical section and counted in
/// [`dropped_envelopes`](Self::dropped_envelopes).
pub struct EmbassyBoundary {
  host: Arc<dyn EmbassyHost>,
  signal: Arc<EmbassyWakeSignal>,
  queue: Mutex<RefCell<Queue>>,
}

impl EmbassyBoundary {
  /// Creates a shard boundary backed by `host` and `signal` with a bounded
  /// default queue capacity.
  pub fn new(host: Arc<dyn EmbassyHost>, signal: Arc<EmbassyWakeSignal>) -> Self {
    Self::with_capacity(host, signal, DEFAULT_BOUNDARY_CAPACITY)
  }

  /// Creates a shard boundary with an explicit bounded queue `capacity`
  /// (clamped to at least 1).
  pub fn with_capacity(host: Arc<dyn EmbassyHost>, signal: Arc<EmbassyWakeSignal>, capacity: usize) -> Self {
    Self { host, signal, queue: Mutex::new(RefCell::new(Queue::with_capacity(capacity))) }
  }

  /// Creates a shard boundary sized to `profile.mailbox_capacity()`.
  pub fn from_profile(host: Arc<dyn EmbassyHost>, signal: Arc<EmbassyWakeSignal>, profile: EmbassyProfile) -> Self {
    Self::with_capacity(host, signal, profile.mailbox_capacity())
  }

  /// Returns the maximum number of envelopes this boundary queues before
  /// applying backpressure.
  #[must_use]
  pub fn capacity(&self) -> usize {
    critical_section::with(|cs| self.queue.borrow_ref(cs).capacity)
  }

  /// Returns how many envelopes were dropped by [`ShardBoundary::post`] due to
  /// a full queue.
  #[must_use]
  pub fn dropped_envelopes(&self) -> u64 {
    critical_section::with(|cs| self.queue.borrow_ref(cs).dropped_envelopes)
  }

  /// Attempts to enqueue `envelope`, returning `Err(envelope)` when the
  /// boundary is closed or at [`capacity`](Self::capacity).
  ///
  /// # Errors
  ///
  /// Returns the unqueued `envelope` so callers can apply backpressure without
  /// losing the message.
  pub fn try_post(&self, envelope: Envelope) -> Result<(), Envelope> {
    let rejected = critical_section::with(|cs| {
      let mut queue = self.queue.borrow_ref_mut(cs);
      if queue.closed || queue.envelopes.len() >= queue.capacity {
        return Some(envelope);
      }
      queue.envelopes.push_back(envelope);
      None
    });
    if let Some(envelope) = rejected {
      return Err(envelope);
    }
    self.signal.notify();
    Ok(())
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

  fn post(&self, envelope: Envelope) {
    let rejected = critical_section::with(|cs| {
      let mut queue = self.queue.borrow_ref_mut(cs);
      if queue.closed {
        return Some(envelope);
      }
      if queue.envelopes.len() >= queue.capacity {
        queue.dropped_envelopes = queue.dropped_envelopes.saturating_add(1);
        return Some(envelope);
      }
      queue.envelopes.push_back(envelope);
      None
    });
    if let Some(envelope) = rejected {
      drop(envelope);
      return;
    }
    self.signal.notify();
  }

  fn poll(&self) -> Option<Envelope> {
    critical_section::with(|cs| self.queue.borrow_ref_mut(cs).envelopes.pop_front())
  }

  /// Polls once without blocking: on a single-executor Embassy target,
  /// synchronous waits cannot sleep without stalling the executor; async
  /// callers await [`EmbassyWakeSignal`] via `AsyncWakeSignal::wait_async`.
  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    critical_section::with(|cs| !self.queue.borrow_ref(cs).envelopes.is_empty())
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    Some(Arc::from(Box::new(SignalForward(Arc::clone(&self.signal))) as Box<dyn WakeSignal>))
  }

  fn close(&self) {
    critical_section::with(|cs| {
      self.queue.borrow_ref_mut(cs).closed = true;
    });
    self.signal.notify();
  }

  fn is_closed(&self) -> bool {
    critical_section::with(|cs| self.queue.borrow_ref(cs).closed)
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
