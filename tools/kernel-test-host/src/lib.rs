//! The execution host the kernel's unit tests link (#1021, #931 S10).
//!
//! The kernel's crate defines no host; the final binary links exactly one
//! (design §2.8). A kernel unit test binary is not a product, so it takes its
//! host from this crate, a dev-dependency of the kernel's crate. The product's
//! code then needs no test-only host and no `cfg(test)` switch, as the owner
//! ruled (#990, #1012).
//!
//! It depends on the port alone, so the kernel's dev graph holds no adaptor.
//! It behaves as the standard library's host of `fraktor-actor-adaptor-std`:
//! it catches with `catch_unwind`, raises with `resume_unwind`, names each
//! thread, reads the wait clock from `Instant`, and sleeps a blocking wait on a
//! condition variable, so the kernel's blocking waits (`blocking-api`) run as
//! they do in the bundle.
//!
//! On a thread named `catches-nothing` it catches no panic, as the hosts of
//! builds without the standard library (`NoopExecutionHost`,
//! `EmbassyExecutionHost`). The kernel's source names no host, so a unit test
//! asks for such a host by the name of its thread.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fraktor_actor_port::{CompletionSignal, ExecutionHost, PanicPayload, WakeSignal};

/// The next thread's name. It starts at 1 and only grows, so it never
/// reaches `usize::MAX`, which names no context.
use core::mem;
use fraktor_actor_port::define_execution_host;
use std::panic;
use std::thread;
use std::thread_local;
static NEXT_THREAD: AtomicUsize = AtomicUsize::new(1);

thread_local! {
  static THREAD: usize = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
  static CATCHES: bool = thread::current().name() != Some("catches-nothing");
}

/// The instant the process first read the wait clock; `wait_time` counts
/// from it.
static WAIT_CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();

/// A wait signal on a condition variable: a raise before the wait is kept,
/// and the wait lowers it.
#[derive(Default)]
struct TestWaitSignal {
  raised: Mutex<bool>,
  wakeup: Condvar,
}

impl WakeSignal for TestWaitSignal {
  fn notify(&self) {
    let mut raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *raised = true;
    self.wakeup.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    let deadline = Instant::now() + max;
    let mut raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !*raised {
      let left = deadline.saturating_duration_since(Instant::now());
      if left.is_zero() {
        break;
      }
      raised = match self.wakeup.wait_timeout(raised, left) {
        | Ok((guard, _)) => guard,
        | Err(poisoned) => poisoned.into_inner().0,
      };
    }
    mem::replace(&mut *raised, false)
  }
}

/// A one-shot completion signal on a condition variable, matching
/// `CondvarCompletionSignal` in `fraktor-actor-adaptor-std`.
#[derive(Default)]
struct TestCompletionSignal {
  done: Mutex<bool>,
  wakeup: Condvar,
}

impl CompletionSignal for TestCompletionSignal {
  fn notify(&self) {
    let mut done = self.done.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *done = true;
    self.wakeup.notify_all();
  }

  fn wait(&self) {
    let mut done = self.done.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !*done {
      done = self.wakeup.wait(done).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
  }
}

/// The host of the kernel's unit tests: it catches and raises panics with the
/// standard library, names each thread, and gives blocking waits a clock and
/// a signal.
pub struct KernelTestHost;

impl ExecutionHost for KernelTestHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    if CATCHES.with(|catches| *catches) {
      return panic::catch_unwind(AssertUnwindSafe(body));
    }
    body();
    Ok(())
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(THREAD.with(|thread| *thread))
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(WAIT_CLOCK_ORIGIN.get_or_init(Instant::now).elapsed())
  }

  /// Draws from the standard library's per-process random keys, as the std
  /// adaptor does.
  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(TestWaitSignal::default()))
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    Some(Box::new(TestCompletionSignal::default()))
  }
}

define_execution_host!(KernelTestHost);
