// SPDX-License-Identifier: Apache-2.0

//! Starts an actor system of the real kernel crate, built with blocking-api,
//! on a host this binary defines, and never asks (control (iii) of A2 on the
//! real kernel, #950). It prints the host it registered as `ask.host`, the
//! label check.py reads from the deadline binaries.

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

/// The host's deadline timer: one thread per deadline. A stop and the run
/// take one flag, so exactly one of them happens.
#[cfg(feature = "deadlines")]
mod deadlines {
  use fraktor_actor_port::define_execution_host;
  use std::thread;
  use std::sync::atomic::{AtomicBool, Ordering};
  use std::sync::Arc;
  use std::time::Duration;

  use fraktor_actor_port::{DeadlineDecision, DeadlineJob, DeadlineTimer};

  impl DeadlineTimer for super::OwnHost {
    fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
      let taken = Arc::new(AtomicBool::new(false));
      let running = Arc::clone(&taken);
      thread::spawn(move || {
        thread::sleep(delay);
        if !running.swap(true, Ordering::SeqCst) {
          if let Some(delivery) = decide() {
            thread::spawn(delivery);
          }
        }
      });
      Box::new(move || {
        taken.store(true, Ordering::SeqCst);
      })
    }
  }

  define_execution_host!(super::OwnHost, deadlines);
}

#[cfg(not(feature = "deadlines"))]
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
}

fn main() {
  let host = if cfg!(feature = "deadlines") { "with_deadlines" } else { "host_only" };
  println!("ask.host={host}");
  let system = ActorSystem::new("RealKernel", Arc::new(QueueBoundary::default()));
  println!("ask.started={}", system.name());
}
