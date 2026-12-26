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
//! they do in the bundle. It is also the deadline timer of the kernel's asks
//! (#931 S10, A2): under `blocking-api` the kernel's system start reads the
//! deadline symbol, so the test binary links one, defined here with the host
//! by `define_execution_host!(KernelTestHost, deadlines)`.
//!
//! On a thread named `catches-nothing` it catches no panic, as the hosts of
//! builds without the standard library (`NoopExecutionHost`,
//! `EmbassyExecutionHost`). The kernel's source names no host, so a unit test
//! asks for such a host by the name of its thread.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fraktor_actor_port::{
  CompletionSignal, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload, WakeSignal,
};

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

/// One scheduled decision, until its time or a stop takes it, and the signal
/// that wakes its thread when a stop does.
struct Deadline {
  decide: Mutex<Option<DeadlineDecision>>,
  changed: Condvar,
}

impl Deadline {
  /// Waits on the deadline's own thread until `at` or a stop. At `at`, takes
  /// the decision and runs it here; the delivery it hands
  /// back runs on a thread of its own, so a delivery that blocks delays no
  /// other deadline.
  fn run_at(&self, at: Instant) {
    let mut waiting = self.decide.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let decide = loop {
      let now = Instant::now();
      if waiting.is_none() || now >= at {
        break waiting.take();
      }
      waiting = match self.changed.wait_timeout(waiting, at - now) {
        | Ok((guard, _)) => guard,
        | Err(poisoned) => poisoned.into_inner().0,
      };
    };
    drop(waiting);
    let Some(decide) = decide else {
      return;
    };
    if let Ok(Some(delivery)) = panic::catch_unwind(AssertUnwindSafe(decide)) {
      thread::Builder::new()
        .name(String::from("kernel-test-deadline-delivery"))
        .spawn(move || drop(panic::catch_unwind(AssertUnwindSafe(delivery))))
        .expect("start a deadline delivery");
    }
  }

  /// Stops the deadline if it has not run, and drops its decision: whoever
  /// takes the decision out first, the stop or its time, is the only one.
  fn cancel(&self) {
    let stopped = self.decide.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take();
    if stopped.is_some() {
      self.changed.notify_all();
    }
    drop(stopped);
  }
}

impl DeadlineTimer for KernelTestHost {
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    // A delay too long for `Instant` never comes.
    let Some(at) = Instant::now().checked_add(delay) else {
      return Box::new(|| {});
    };
    let deadline = Arc::new(Deadline { decide: Mutex::new(Some(decide)), changed: Condvar::new() });
    let waiting = Arc::clone(&deadline);
    thread::Builder::new()
      .name(String::from("kernel-test-deadline"))
      .spawn(move || waiting.run_at(at))
      .expect("start a deadline");
    Box::new(move || deadline.cancel())
  }
}

define_execution_host!(KernelTestHost, deadlines);
