// SPDX-License-Identifier: Apache-2.0

//! The hosts the binary links, by its features, and the name of the one the
//! kernel runs on, printed as `ask.host=<name>` for check.py.

#[cfg(feature = "host-only")]
extern crate deadline_host_only as _;
#[cfg(feature = "with-deadlines")]
extern crate deadline_host_with_deadlines as _;
#[cfg(feature = "old-host")]
extern crate deadline_old_host as _;

/// Host A defined in the binary itself, whose object the linker always
/// takes: `define_execution_host!(HostOnlyInBinary)`, without a deadline
/// timer (control (ii)). It names its contexts as host A does.
use std::hint;
#[cfg(feature = "host-only-in-binary")]
mod host_only_in_binary {
  use std::panic;
  use fraktor_actor_port as port;
  use port::{ExecutionHost, PanicPayload};

  struct HostOnlyInBinary;

  impl ExecutionHost for HostOnlyInBinary {
    fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
      panic::catch_unwind(panic::AssertUnwindSafe(body))
    }

    fn resume(&self, payload: PanicPayload) -> ! {
      panic::resume_unwind(payload)
    }

    fn context_id(&self) -> Option<usize> {
      Some(1002)
    }

    fn random_u64(&self) -> u64 {
      0x5eed
    }
  }

  port::define_execution_host!(HostOnlyInBinary);
}

/// A host and deadline timer of the user's own, defined in the binary with
/// `define_execution_host!(OwnWithDeadlines, deadlines)`, next to the
/// bundle's stand-in (#953). Both symbols carry the marker of this one
/// invocation, so the marker check alone cannot tell it from the bundle's.
#[cfg(feature = "own-with-deadlines-in-binary")]
mod own_with_deadlines_in_binary {
  use std::panic;
  use std::thread;
  use std::{
    sync::{
      atomic::{AtomicBool, Ordering},
      Arc,
    },
    time::Duration,
  };

  use fraktor_actor_port as port;
  use port::{DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload};

  struct OwnWithDeadlines;

  impl ExecutionHost for OwnWithDeadlines {
    fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
      panic::catch_unwind(panic::AssertUnwindSafe(body))
    }

    fn resume(&self, payload: PanicPayload) -> ! {
      panic::resume_unwind(payload)
    }

    fn context_id(&self) -> Option<usize> {
      Some(1004)
    }

    fn random_u64(&self) -> u64 {
      0x5eed
    }
  }

  impl DeadlineTimer for OwnWithDeadlines {
    /// Decides on a thread of its own after the delay, and delivers there.
    fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
      let cancelled = Arc::new(AtomicBool::new(false));
      let seen = Arc::clone(&cancelled);
      thread::spawn(move || {
        thread::sleep(delay);
        if !seen.load(Ordering::SeqCst) {
          if let Some(delivery) = decide() {
            delivery();
          }
        }
      });
      Box::new(move || cancelled.store(true, Ordering::SeqCst))
    }
  }

  port::define_execution_host!(OwnWithDeadlines, deadlines);
}

/// Prints the host whose symbol the binary resolved, then starts a system,
/// which under blocking-api reads the deadline timer (and, under option (a),
/// compares its marker with the host's).
pub fn print_host_and_start() {
  // Makes the linker take host A's object first (control (ii)).
  #[cfg(feature = "host-only-first")]
  hint::black_box(deadline_host_only::pull_first());
  // The same for the old host.
  #[cfg(feature = "old-host-first")]
  hint::black_box(deadline_old_host::pull_first());
  let host = match deadline_kernel::execution_context() {
    | Some(1001) => "with_deadlines",
    | Some(1002) => "host_only",
    | Some(1003) => "old",
    | Some(1004) => "own_with_deadlines",
    | _ => "unknown",
  };
  println!("ask.host={host}");
  deadline_kernel::start();
}
