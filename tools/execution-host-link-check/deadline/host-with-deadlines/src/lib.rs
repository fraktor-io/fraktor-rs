// SPDX-License-Identifier: Apache-2.0

//! Host B of the deadline link controls: one invocation,
//! `define_execution_host!(HostWithDeadlines, deadlines)`, defines the host
//! and its deadline timer. The host names every context
//! `WITH_DEADLINES_CONTEXT`, so a binary can tell which host it linked.

use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::time::Duration;

#[cfg(not(feature = "port-v0-99-0"))]
use fraktor_actor_port as port;
#[cfg(feature = "port-v0-99-0")]
use port_v0_99_0 as port;

use port::{DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload};

/// The context every caller is named by on this host.
use std::panic;
use std::thread;
pub const WITH_DEADLINES_CONTEXT: usize = 1001;

/// A host with a deadline timer.
pub struct HostWithDeadlines;

impl ExecutionHost for HostWithDeadlines {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(panic::AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(WITH_DEADLINES_CONTEXT)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }
}

impl DeadlineTimer for HostWithDeadlines {
  /// Decides on a thread of its own after the delay, and delivers on another.
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    let state = Arc::new(AtomicU8::new(0));
    let claimed = Arc::clone(&state);
    thread::spawn(move || {
      thread::sleep(delay);
      if claimed.compare_exchange(0, 2, Ordering::SeqCst, Ordering::SeqCst).is_ok() {
        if let Some(delivery) = decide() {
          thread::spawn(delivery);
        }
      }
    });
    Box::new(move || {
      let _ = state.compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst);
    })
  }
}

port::define_execution_host!(HostWithDeadlines, deadlines);
