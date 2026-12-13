// SPDX-License-Identifier: Apache-2.0

//! The root key of #1293 is the one key not handed down by a held lock, so
//! it is checked at run time: a context that already holds one cannot claim
//! another. A `Waker::wake` that takes a keyed lock on the waking context
//! (the #1229 shape) lands there.

extern crate kernel_test_host;

mod common;

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  task::{Wake, Waker},
  time::Duration,
};

use common::{run_bounded, Ending};
use lock_discipline_trial::{lock_order, with_root_key, KeyedCell, SpinRawLock};

use std::thread;
lock_order!(Driver, Task);

/// How long a call that is expected to panic may take to get there.
const PANIC_LIMIT: Duration = Duration::from_secs(10);

/// A task whose waker polls it again under the driver's lock, as the waker
/// of #1229 did.
struct PollingWaker {
  driver: Arc<KeyedCell<Driver, u32>>,
}

impl Wake for PollingWaker {
  fn wake(self: Arc<Self>) {
    with_root_key(|key| self.driver.with(key, |polls, _| *polls += 1));
  }
}

/// The fix of #1229: the waker only marks the task, and the driver polls it
/// after its lock is released.
struct MarkingWaker {
  woken: AtomicBool,
}

impl Wake for MarkingWaker {
  fn wake(self: Arc<Self>) {
    self.woken.store(true, Ordering::Release);
  }
}

fn driver() -> Arc<KeyedCell<Driver, u32>> {
  Arc::new(KeyedCell::new(Box::new(SpinRawLock::default()), 0))
}

#[test]
fn a_waker_that_locks_on_the_waking_context_panics() {
  let ending = run_bounded(PANIC_LIMIT, || {
    let driver = driver();
    let waker = Waker::from(Arc::new(PollingWaker { driver: Arc::clone(&driver) }));
    with_root_key(|key| driver.with(key, |_, _| waker.wake_by_ref()));
  });
  match ending {
    | Ending::Panicked(message) => assert!(message.contains("claimed a root lock key"), "{message}"),
    | other => panic!("expected a panic, got {other:?}"),
  }
}

#[test]
fn a_waker_that_only_marks_returns() {
  let driver = driver();
  let marking = Arc::new(MarkingWaker { woken: AtomicBool::new(false) });
  let waker = Waker::from(Arc::clone(&marking));
  with_root_key(|key| driver.with(key, |_, _| waker.wake_by_ref()));
  assert!(marking.woken.load(Ordering::Acquire));
}

#[test]
fn the_polling_waker_on_another_context_is_not_refused() {
  let driver = driver();
  let waker = Waker::from(Arc::new(PollingWaker { driver: Arc::clone(&driver) }));
  thread::spawn(move || waker.wake()).join().expect("another context claims its own root");
  assert_eq!(with_root_key(|key| driver.with(key, |polls, _| *polls)), 1);
}

#[test]
fn nested_keyed_locks_in_order_run() {
  let driver = driver();
  let task = KeyedCell::<Task, u32>::new(Box::new(SpinRawLock::default()), 5);
  let seen = with_root_key(|key| driver.with(key, |polls, key| task.with(key, |state, _| *polls + *state)));
  assert_eq!(seen, 5);
}
