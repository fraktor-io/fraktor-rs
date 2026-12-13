// SPDX-License-Identifier: Apache-2.0

//! The detector of #1294 turns a re-entry into a panic that names the lock,
//! where the same lock without it hangs.

extern crate kernel_test_host;

mod common;

use std::{
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use common::{run_bounded, Ending};
use fraktor_actor_port::sync::{LockFactory, RawLock};
use lock_discipline_trial::{OwnerCheckedLock, OwnerCheckedLockFactory, SpinRawLock};

/// A lock on `std::sync::Mutex`. Taking it again on the same thread blocks
/// that thread for good without burning a core, which lets a test watch a
/// hang from the outside.
use std::panic;
use std::sync::TryLockError;
use std::thread;
#[derive(Default)]
struct StdRawLock(Mutex<()>);

// SAFETY: one guard lives at a time, the mutex orders the sections, and the
// guard drops on unwind; the poison it leaves is ignored.
unsafe impl RawLock for StdRawLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    let _guard = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    section();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    let _guard = match self.0.try_lock() {
      | Ok(guard) => guard,
      | Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
      | Err(TryLockError::WouldBlock) => return false,
    };
    section();
    true
  }
}

/// How long a call that is expected to panic may take to get there.
const PANIC_LIMIT: Duration = Duration::from_secs(10);
/// How long a call that is expected to hang is watched before it counts as
/// hung.
const HANG_LIMIT: Duration = Duration::from_millis(300);

fn reenter(lock: &dyn RawLock) {
  lock.lock(&mut || lock.lock(&mut || {}));
}

/// The #1282 shape: an operation that runs the caller's action under its
/// lock, and an action that calls a locking operation of the same value.
struct Switch {
  lock: Box<dyn RawLock>,
  on: AtomicBool,
}

impl Switch {
  fn switch_off(&self) -> bool {
    let mut changed = false;
    self.lock.lock(&mut || changed = self.on.swap(false, Ordering::SeqCst));
    changed
  }

  fn switch_on_with(&self, action: impl FnOnce()) {
    let mut action = Some(action);
    self.lock.lock(&mut || {
      self.on.store(true, Ordering::SeqCst);
      if let Some(action) = action.take() {
        action();
      }
    });
  }
}

#[test]
fn a_reentry_panics_with_the_lock_name() {
  let ending = run_bounded(PANIC_LIMIT, || {
    let lock = OwnerCheckedLock::new(Box::new(StdRawLock::default()), "mailbox gate");
    reenter(&lock);
  });
  match ending {
    | Ending::Panicked(message) => {
      assert!(message.contains("lock `mailbox gate` taken again"), "{message}");
    },
    | other => panic!("expected a panic, got {other:?}"),
  }
}

#[test]
fn the_same_reentry_without_the_detector_hangs() {
  let ending = run_bounded(HANG_LIMIT, || reenter(&StdRawLock::default()));
  assert_eq!(ending, Ending::StillRunning);
}

#[test]
fn a_spin_lock_reentry_panics_instead_of_spinning() {
  let ending = run_bounded(PANIC_LIMIT, || {
    let lock = OwnerCheckedLock::new(Box::new(SpinRawLock::default()), "switch");
    reenter(&lock);
  });
  assert!(matches!(ending, Ending::Panicked(_)), "{ending:?}");
}

#[test]
fn the_switch_shape_of_1282_panics_with_the_name() {
  let ending = run_bounded(PANIC_LIMIT, || {
    let switch =
      Switch { lock: OwnerCheckedLockFactory::new(Std).new_named_lock("Switch"), on: AtomicBool::new(false) };
    switch.switch_on_with(|| {
      switch.switch_off();
    });
  });
  match ending {
    | Ending::Panicked(message) => assert!(message.contains("lock `Switch`"), "{message}"),
    | other => panic!("expected a panic, got {other:?}"),
  }
}

#[test]
fn the_switch_shape_of_1282_hangs_without_the_detector() {
  let ending = run_bounded(HANG_LIMIT, || {
    let switch = Switch { lock: Std.new_lock(), on: AtomicBool::new(false) };
    switch.switch_on_with(|| {
      switch.switch_off();
    });
  });
  assert_eq!(ending, Ending::StillRunning);
}

#[test]
fn a_host_without_context_names_keeps_the_inner_behaviour() {
  let ending = run_bounded(HANG_LIMIT, || {
    let lock = OwnerCheckedLock::with_context(Box::new(StdRawLock::default()), "no context", || None);
    reenter(&lock);
  });
  assert_eq!(ending, Ending::StillRunning);
}

#[test]
fn another_thread_waits_and_is_not_taken_for_a_reentry() {
  let lock = Arc::new(OwnerCheckedLock::new(Box::new(SpinRawLock::default()), "counter"));
  let count = Arc::new(AtomicUsize::new(0));
  let workers: Vec<_> = (0..4)
    .map(|_| {
      let lock = Arc::clone(&lock);
      let count = Arc::clone(&count);
      thread::spawn(move || {
        for _ in 0..10_000 {
          lock.lock(&mut || {
            let seen = count.load(Ordering::Relaxed);
            count.store(seen + 1, Ordering::Relaxed);
          });
        }
      })
    })
    .collect();
  for worker in workers {
    worker.join().expect("no worker is taken for a re-entry");
  }
  assert_eq!(count.load(Ordering::Relaxed), 40_000);
}

#[test]
fn an_unwound_section_frees_the_owner_record() {
  let lock = OwnerCheckedLock::new(Box::new(StdRawLock::default()), "unwound");
  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| lock.lock(&mut || panic!("in section"))));
  assert!(unwound.is_err());
  let mut entered = false;
  lock.lock(&mut || entered = true);
  assert!(entered, "the holder record was cleared on unwind");
}

struct Std;

impl LockFactory for Std {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(StdRawLock::default())
  }
}
