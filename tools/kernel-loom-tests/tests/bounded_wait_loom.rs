// SPDX-License-Identifier: Apache-2.0

//! loom over every interleaving of a sender waiting for room in a bounded
//! mailbox (#1264). Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fraktor_actor_port::{ExecutionHost, PanicPayload, WakeSignal};
use kernel_loom_tests::bounded_wait::{self, Version};
use loom::sync::{Condvar, Mutex};

/// A wait signal on loom's condition variable: a raise before the wait is
/// kept, and the wait lowers it. A wait ends only when the signal is raised.
use core::mem;
use fraktor_actor_port::define_execution_host;
#[derive(Default)]
struct LoomWaitSignal {
  raised: Mutex<bool>,
  wakeup: Condvar,
}

impl WakeSignal for LoomWaitSignal {
  fn notify(&self) {
    let mut raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    *raised = true;
    self.wakeup.notify_all();
  }

  fn wait(&self, _max: Duration) -> bool {
    let mut raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !*raised {
      raised = self.wakeup.wait(raised).unwrap_or_else(|poisoned| poisoned.into_inner());
    }
    mem::replace(&mut *raised, false)
  }
}

/// The host of the models: its wait clock never moves, so a wait ends only
/// by its signal, and its signals are loom's.
struct LoomHost;

impl ExecutionHost for LoomHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(LoomWaitSignal::default()))
  }
}

define_execution_host!(LoomHost);

/// Runs `model` under loom, prints how many interleavings it tried and how
/// long that took, and returns the message of the failure it found, if any.
fn explore(name: &str, model: fn()) -> Option<String> {
  let started = Instant::now();
  let iterations = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&iterations);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    loom::model(move || {
      counted.fetch_add(1, Ordering::Relaxed);
      model();
    });
  }));
  println!("{name}: {} interleavings, {:?}", iterations.load(Ordering::Relaxed), started.elapsed());
  outcome.err().map(|payload| {
    payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
      .unwrap_or_default()
  })
}

#[test]
fn a_sender_on_a_queue_of_capacity_zero_is_refused_in_every_order_with_the_close() {
  let failure = explore("close_while_a_sender_offers(Current)", || {
    bounded_wait::close_while_a_sender_offers(Version::Current);
  });

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_sender_left_waiting_by_the_queue_before_a79cb2f() {
  let failure = explore("close_while_a_sender_offers(BeforeA79cb2f)", || {
    bounded_wait::close_while_a_sender_offers(Version::BeforeA79cb2f);
  });

  let message = failure.expect("loom finds the order in which the close comes between the offer and the wait");
  assert!(message.contains("deadlock"), "the sender waits on a signal nothing raises: {message}");
}

#[test]
fn every_envelope_ends_once_when_a_waiting_sender_meets_a_take_and_a_close() {
  let failure = explore("wait_for_room_while_taken_and_closed(Current)", || {
    bounded_wait::wait_for_room_while_taken_and_closed(Version::Current);
  });

  assert_eq!(failure, None);
}

#[test]
fn a_loom_lock_runs_the_next_section_after_one_unwinds() {
  use fraktor_actor_port::sync::LockFactory;
  use kernel_loom_tests::loom_lock_factory::LoomLockFactory;

  let failure = explore("loom lock after an unwind", || {
    let lock = LoomLockFactory.new_lock();
    let unwound = panic::catch_unwind(AssertUnwindSafe(|| lock.lock(&mut || panic!("inside the section"))));
    assert!(unwound.is_err());
    let mut ran = false;
    lock.lock(&mut || ran = true);
    assert!(ran, "the next section runs");
  });

  assert_eq!(failure, None);
}
