// SPDX-License-Identifier: Apache-2.0

//! Contexts that wait for the kernel's re-entrant lock while its holder
//! leaves, unwinds, or gives it up for a while on another thread (#2535).
//!
//! The cell is the kernel's own, with the lock inside it on
//! [`LoomLockFactory`] and its signals on loom's condition variable, so loom
//! tries every order of its closed sections, its sleeps and its raises. A wait
//! without a limit ends only when its signal is raised: a context that nobody
//! raises shows up as a deadlock, where the product would look at the lock
//! again after a second. A wait with a limit is over as soon as it begins, and
//! loom puts the look that follows at every place among the others' steps.
//!
//! The value in the cell is one that loom watches. Two contexts that reach it
//! at once fail the model, and so does one that is not ordered after the last.

use alloc::boxed::Box;
use core::cell::Cell;
use core::mem;
use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_port::{sync::LockFactory, ExecutionHost, PanicPayload, UniqueContextId, WakeSignal};
use loom::cell::UnsafeCell;
use loom::sync::{Condvar, Mutex};
use loom::thread;

use crate::kernel::sync::{Arc, Entered, ReentrantCell};
use crate::loom_lock_factory::LoomLockFactory;

/// The limit of a wait that has one. It is shorter than the longest sleep of a
/// wait without one, so a signal can tell them apart.
pub(crate) const LIMIT: Duration = Duration::from_millis(50);

loom::thread_local! {
  static CONTEXT: Cell<Option<usize>> = Cell::new(None);
  static NOW: Cell<Duration> = Cell::new(Duration::ZERO);
  static WAIT_UNWINDS: Cell<bool> = Cell::new(false);
  static RAISES_GET_LOST: Cell<bool> = Cell::new(false);
}

/// The host of the models. It names each thread as the model does, and gives
/// it a clock that only the thread's own waits move.
pub struct WaitingHost;

impl ExecutionHost for WaitingHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    CONTEXT.with(Cell::get)
  }

  fn unique_context_id(&self) -> Option<UniqueContextId> {
    // SAFETY: each model gives its threads numbers of their own, and no other host makes proofs beside it.
    self.context_id().map(|own| unsafe { UniqueContextId::new(own) })
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(NOW.with(Cell::get))
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(Signal { raised: Mutex::new(false), wakeup: Condvar::new() }))
  }
}

/// A signal on loom's condition variable: a raise before the wait is kept,
/// and the wait lowers it.
struct Signal {
  raised: Mutex<bool>,
  wakeup: Condvar,
}

impl WakeSignal for Signal {
  fn notify(&self) {
    if RAISES_GET_LOST.with(Cell::get) {
      return;
    }
    *self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
    self.wakeup.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    let mut raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if max <= LIMIT {
      NOW.with(|now| now.set(now.get() + max));
      return mem::take(&mut *raised);
    }
    while !*raised {
      raised = self.wakeup.wait(raised).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
    *raised = false;
    drop(raised);
    if WAIT_UNWINDS.with(Cell::get) {
      panic::resume_unwind(Box::new(Unwinding));
    }
    true
  }
}

/// The payload of the unwinds that a model asks for.
struct Unwinding;

type Counter = ReentrantCell<UnsafeCell<u32>>;

fn counter() -> Arc<Counter> {
  Arc::new(ReentrantCell::new(LoomLockFactory.new_lock(), "counter", UnsafeCell::new(0)))
}

/// Makes the calling thread that of `context`.
pub(crate) fn name_context(context: usize) {
  CONTEXT.with(|name| name.set(Some(context)));
}

/// Runs `body` as the thread of `context`.
pub(crate) fn spawn<T: 'static>(context: usize, body: impl FnOnce() -> T + 'static) -> thread::JoinHandle<T> {
  thread::spawn(move || {
    name_context(context);
    body()
  })
}

/// Enters and counts one.
fn count(cell: &Counter) {
  count_inside(&cell.enter());
}

/// Enters, enters again, and counts one inside.
fn count_two_levels_in(cell: &Counter) {
  let _outer = cell.enter();
  count(cell);
}

fn count_inside(entered: &Entered<'_, UnsafeCell<u32>>) {
  // SAFETY: loom checks what this relies on: no other context reaches the
  // value at the same time.
  entered.borrow().with_mut(|count| unsafe { *count += 1 });
}

/// Nobody holds the lock, and every context counted once.
fn ends_with(cell: &Counter, counted: u32) {
  assert!(!cell.is_held(), "every context gave back what it took");
  // SAFETY: as in `count_inside`.
  let found = cell.enter().borrow().with(|count| unsafe { *count });
  assert_eq!(found, counted, "every context that got in counted once");
}

fn unwinds(body: impl FnOnce()) -> bool {
  match panic::catch_unwind(AssertUnwindSafe(body)) {
    | Ok(()) => false,
    | Err(payload) if payload.is::<Unwinding>() => true,
    | Err(payload) => panic::resume_unwind(payload),
  }
}

/// What becomes of a raise.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Raises {
  Arrive,
  /// The signals of the holder's raises stay down, as if it raised nobody.
  GetLost,
}

/// Two contexts enter twice each and count.
pub fn two_contexts_count(raises: Raises) {
  let cell = counter();
  let other = {
    let cell = Arc::clone(&cell);
    spawn(1, move || count_two_levels_in(&cell))
  };

  RAISES_GET_LOST.with(|lost| lost.set(raises == Raises::GetLost));
  CONTEXT.with(|name| name.set(Some(0)));
  count_two_levels_in(&cell);
  other.join().expect("the other context");

  ends_with(&cell, 2);
}

/// The holder leaves beside a context whose limit runs out and one without a
/// limit. The one without a limit goes on, wherever the other one stood in
/// line and whether it took the lock in time or not.
pub fn a_limit_runs_out_while_the_holder_leaves() {
  let cell = counter();
  CONTEXT.with(|name| name.set(Some(0)));
  let held = cell.enter();
  let limited = {
    let cell = Arc::clone(&cell);
    thread::spawn(move || {
      CONTEXT.with(|name| name.set(Some(1)));
      let entered = cell.enter_within(LIMIT);
      entered.iter().for_each(count_inside);
      u32::from(entered.is_some())
    })
  };
  let patient = {
    let cell = Arc::clone(&cell);
    spawn(2, move || count(&cell))
  };

  drop(held);
  let counted = limited.join().expect("the context with a limit");
  patient.join().expect("the context without a limit");

  ends_with(&cell, counted + 1);
}

/// The holder unwinds out of two levels beside a waiting context.
pub fn a_holder_unwinds() {
  let cell = counter();
  CONTEXT.with(|name| name.set(Some(0)));
  let outer = cell.enter();
  let waiting = {
    let cell = Arc::clone(&cell);
    spawn(1, move || count(&cell))
  };

  let unwound = unwinds(|| {
    let _outer = outer;
    let _inner = cell.enter();
    panic::resume_unwind(Box::new(Unwinding));
  });
  assert!(unwound, "the unwind goes on");
  waiting.join().expect("the waiting context");

  ends_with(&cell, 1);
}

/// The holder gives the lock up at both its levels, and takes it back.
pub fn a_holder_suspends_the_lock() {
  let cell = counter();
  let other = {
    let cell = Arc::clone(&cell);
    spawn(1, move || count(&cell))
  };

  CONTEXT.with(|name| name.set(Some(0)));
  let outer = cell.enter();
  let inner = cell.enter().suspend().resume();
  count_inside(&inner);
  drop(inner);
  drop(outer);
  other.join().expect("the other context");

  ends_with(&cell, 2);
}

/// Two contexts wait, and the wait of one unwinds when it is raised. The other
/// one still goes on.
pub fn a_wait_unwinds_beside_another_one() {
  let cell = counter();
  CONTEXT.with(|name| name.set(Some(0)));
  let held = cell.enter();
  let failing = {
    let cell = Arc::clone(&cell);
    thread::spawn(move || {
      CONTEXT.with(|name| name.set(Some(1)));
      WAIT_UNWINDS.with(|unwinds| unwinds.set(true));
      u32::from(!unwinds(|| count(&cell)))
    })
  };
  let waiting = {
    let cell = Arc::clone(&cell);
    spawn(2, move || count(&cell))
  };

  drop(held);
  let counted = failing.join().expect("the context whose wait unwinds");
  waiting.join().expect("the other context");

  ends_with(&cell, counted + 1);
}
