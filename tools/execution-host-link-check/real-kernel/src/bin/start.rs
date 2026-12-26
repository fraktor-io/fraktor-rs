// SPDX-License-Identifier: Apache-2.0

//! Starts an actor system of the real kernel crate, built with blocking-api,
//! on a host this binary defines (#950). It prints the name of the system it
//! started as `start.system`, which check.py reads.

use std::sync::LazyLock;
use std::time::Instant;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::{ExecutionHost, PanicPayload};

/// The host of this binary: it catches with `catch_unwind` and names every
/// caller by one context.
use fraktor_actor_port::define_execution_host;
use std::panic;
use std::sync::MutexGuard;
struct OwnHost;

impl ExecutionHost for OwnHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(panic::AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

define_execution_host!(OwnHost);

/// A boundary that queues the envelopes in memory, until it closes.
#[derive(Default)]
struct QueueBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  closed: AtomicBool,
}

impl QueueBoundary {
  fn queue(&self) -> MutexGuard<'_, VecDeque<Envelope>> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

impl ShardBoundary for QueueBoundary {
  fn post(&self, envelope: Envelope) {
    if !self.closed.load(Ordering::SeqCst) {
      self.queue().push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue().is_empty()
  }

  fn close(&self) {
    self.closed.store(true, Ordering::SeqCst);
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

fn main() {
  let system = ActorSystem::new("RealKernel", Arc::new(QueueBoundary::default()));
  println!("start.system={}", system.name());
}
