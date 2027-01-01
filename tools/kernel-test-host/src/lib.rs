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
//!
//! On a thread named `answers-usize-max` it names the context `usize::MAX`, the
//! number that stands for no context (#2456).
//!
//! A test may also take over the blocking waits of one thread with
//! [`fraktor_kernel_test_host_with_waits`], read what one thread prints with
//! [`fraktor_kernel_test_host_capture_standard_out`], and ask which catch runs
//! with [`fraktor_kernel_test_host_innermost_catch`]. The kernel's tests reach
//! them by their symbols, as the kernel reaches the host, and name no host.

use std::cell::{Cell, RefCell};
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::panic::AssertUnwindSafe;
use std::ptr;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fraktor_actor_port::{CompletionSignal, ExecutionHost, PanicPayload, UniqueContextId, WakeSignal};

/// The next thread's name. It starts at 1 and only grows, so it never
/// reaches `usize::MAX`, which names no context.
use core::mem;
use fraktor_actor_port::define_execution_host;
use std::panic;
use std::thread;
use std::thread_local;
static NEXT_THREAD: AtomicUsize = AtomicUsize::new(1);

/// The number of the next catch. It starts at 1, because 0 stands for no catch.
static NEXT_CATCH: AtomicUsize = AtomicUsize::new(1);

thread_local! {
  static THREAD: usize = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
  static CATCHES: bool = thread::current().name() != Some("catches-nothing");
  static ANSWERS_MAX: bool = thread::current().name() == Some("answers-usize-max");
  static WAIT_HOOK: RefCell<Option<WaitHook>> = const { RefCell::new(None) };
  static INNERMOST_CATCH: Cell<usize> = const { Cell::new(0) };
  static PRINTED: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
}

/// A test's part in the blocking waits of one thread.
#[derive(Clone)]
struct WaitHook {
  /// Turns a reading of the wait clock into the one that the thread gets.
  wait_time: Rc<dyn Fn(Duration) -> Duration>,
  /// Turns the limit of a sleep into the time that the thread may sleep. The
  /// call may block.
  before_sleep: Rc<dyn Fn(Duration) -> Duration>,
}

/// Runs `body` with the hook on the blocking waits of the calling thread.
///
/// The kernel's `tests/wait_hook.rs` declares this symbol with the same types.
#[no_mangle]
pub fn fraktor_kernel_test_host_with_waits(
  wait_time: Rc<dyn Fn(Duration) -> Duration>,
  before_sleep: Rc<dyn Fn(Duration) -> Duration>,
  body: &mut dyn FnMut(),
) {
  struct Unhook(Option<WaitHook>);

  impl Drop for Unhook {
    fn drop(&mut self) {
      WAIT_HOOK.set(self.0.take());
    }
  }

  let _unhook = Unhook(WAIT_HOOK.replace(Some(WaitHook { wait_time, before_sleep })));
  body();
}

/// The hook of the calling thread. A thread that ends has none any more.
fn wait_hook() -> Option<WaitHook> {
  WAIT_HOOK.try_with(|hook| hook.borrow().clone()).ok().flatten()
}

/// Runs `body`, and returns the lines that the calling thread writes to the
/// standard output meanwhile.
///
/// The kernel's `tests/standard_out.rs` declares this symbol with the same types.
#[no_mangle]
pub fn fraktor_kernel_test_host_capture_standard_out(body: &mut dyn FnMut()) -> Vec<String> {
  let outer = PRINTED.replace(Some(Vec::new()));
  body();
  PRINTED.replace(outer).unwrap_or_default()
}

/// Returns the number of the innermost catch of the host that runs on the calling
/// thread, or 0 when none does. No two catches have the same number.
///
/// A panic ends the catch in which it is raised. So a value that is dropped in a
/// catch where one was raised already drops while that panic unwinds, with no
/// catch between the two.
///
/// The kernel's `collections/value_drop_mbt_test/brittle_test.rs` declares this
/// symbol with the same type.
#[no_mangle]
pub fn fraktor_kernel_test_host_innermost_catch() -> usize {
  INNERMOST_CATCH.get()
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
    let max = wait_hook().map_or(max, |hook| (hook.before_sleep)(max));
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
      let outer = INNERMOST_CATCH.replace(NEXT_CATCH.fetch_add(1, Ordering::Relaxed));
      let outcome = panic::catch_unwind(AssertUnwindSafe(body));
      INNERMOST_CATCH.set(outer);
      return outcome;
    }
    body();
    Ok(())
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    if ANSWERS_MAX.with(|answers_max| *answers_max) {
      return Some(usize::MAX);
    }
    Some(THREAD.with(|thread| *thread))
  }

  fn unique_context_id(&self) -> Option<UniqueContextId> {
    if ANSWERS_MAX.with(|answers_max| *answers_max) {
      return None;
    }
    let own = THREAD.with(|thread| ptr::from_ref(thread).addr());
    // SAFETY: the caller runs in this thread, whose variable has the address for as long as the thread lives.
    Some(unsafe { UniqueContextId::new(own) })
  }

  fn wait_time(&self) -> Option<Duration> {
    let now = WAIT_CLOCK_ORIGIN.get_or_init(Instant::now).elapsed();
    Some(wait_hook().map_or(now, |hook| (hook.wait_time)(now)))
  }

  fn write_standard_out(&self, line: &str) {
    PRINTED.with_borrow_mut(|printed| printed.as_mut().map(|lines| lines.push(line.to_owned())));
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
