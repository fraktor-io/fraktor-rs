// SPDX-License-Identifier: Apache-2.0

//! loom over every interleaving of a sender waiting for room in a bounded
//! mailbox (#1264). Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use std::panic::{self, AssertUnwindSafe};
use std::time::Duration;

use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};
use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload, WakeSignal};
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::bounded_wait::{self, Version, WATCHED};
use kernel_loom_tests::explore;
use kernel_loom_tests::loom_lock_factory::{LoomLock, LoomLockFactory};
use kernel_loom_tests::loom_wait_signal::LoomWaitSignal;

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

/// Runs `model` under loom with `WATCHED` atomics visible, prints how many
/// interleavings it tried and how long that took, and returns the message of
/// the failure it found, if any.
fn explore(name: &str, model: fn()) -> Option<String> {
  explore::explore(name, WATCHED, LeftOut::Nothing, model)
}

#[test]
fn a_sender_on_a_queue_of_capacity_zero_is_refused_in_every_order_with_the_close() {
  for lock in LoomLock::SOUND {
    let failure = lock.run(|| {
      explore("close_while_a_sender_offers(Current)", || {
        bounded_wait::close_while_a_sender_offers(Version::Current);
      })
    });

    assert_eq!(failure, None, "{lock:?}");
  }
}

#[test]
fn loom_finds_the_sender_left_waiting_by_the_queue_before_a79cb2f() {
  for lock in LoomLock::SOUND {
    let failure = lock.run(|| {
      explore("close_while_a_sender_offers(BeforeA79cb2f)", || {
        bounded_wait::close_while_a_sender_offers(Version::BeforeA79cb2f);
      })
    });

    let message = failure.expect("loom finds the order in which the close comes between the offer and the wait");
    assert!(message.contains("deadlock"), "{lock:?}: the sender waits on a signal nothing raises: {message}");
  }
}

/// The lock that writes `try_acquire` and `release` goes through loom's mutex
/// twice for each section, which gives the model with three threads too many
/// orders to try them all. loom tries those that take the processor from a
/// thread that could go on at most this often.
const SWITCHES: Option<usize> = Some(4);

#[test]
fn every_envelope_ends_once_when_a_waiting_sender_meets_a_take_and_a_close() {
  for (lock, switches) in [(LoomLock::SectionsOnly, None), (LoomLock::TakeAndRelease, SWITCHES)] {
    let failure = lock.run(|| {
      explore::explore_within(
        switches,
        "wait_for_room_while_taken_and_closed(Current)",
        WATCHED,
        LeftOut::Nothing,
        || bounded_wait::wait_for_room_while_taken_and_closed(Version::Current),
      )
    });

    assert_eq!(failure, None, "{lock:?}");
  }
}

/// The model passes on both sound locks. Here only the `release` is broken: a
/// thread that finds the lock held after a `try_acquire` sleeps for good. So
/// loom runs the two calls, and a thread that waits for the second one.
#[test]
fn loom_finds_the_thread_that_a_release_does_not_wake() {
  let failure = LoomLock::ReleaseWakesNobody.run(|| {
    explore("close_while_a_sender_offers(Current)", || {
      bounded_wait::close_while_a_sender_offers(Version::Current);
    })
  });

  let message = failure.expect("loom finds the order in which a thread waits for a lock taken with try_acquire");
  assert!(message.contains("deadlock"), "the thread waits for a lock that is free: {message}");
}

/// Releases a lock that `try_acquire` took, as the kernel does, also when it
/// unwinds.
struct Taken<'a>(&'a dyn RawLock);

impl Drop for Taken<'_> {
  fn drop(&mut self) {
    // SAFETY: the test makes this value right after `try_acquire` took the
    // lock, on the same thread, and nothing else releases it.
    unsafe { self.0.release() };
  }
}

#[test]
fn a_loom_lock_runs_the_next_section_after_one_unwinds() {
  for loom_lock in LoomLock::SOUND {
    let failure = loom_lock.run(|| {
      explore("loom lock after an unwind", || {
        let lock = LoomLockFactory.new_lock();
        let unwinds = |body: &dyn Fn()| panic::catch_unwind(AssertUnwindSafe(body)).is_err();
        assert!(unwinds(&|| lock.lock(&mut || panic!("inside the section"))));
        assert!(unwinds(&|| assert!(!lock.try_lock(&mut || panic!("inside the section")))));
        match lock.try_acquire() {
          | Ok(()) => {
            let taken = Taken(&*lock);
            assert_eq!(lock.try_acquire(), Err(AcquireRefusal::Held));
            assert!(!lock.try_lock(&mut || unreachable!("the lock is held")));
            let unwound = panic::catch_unwind(AssertUnwindSafe(move || {
              let _taken = taken;
              panic!("between the two calls");
            }));
            assert!(unwound.is_err());
          },
          | Err(refusal) => assert_eq!(refusal, AcquireRefusal::SectionsOnly),
        }
        let mut ran = false;
        lock.lock(&mut || ran = true);
        assert!(ran, "the next section runs");
      })
    });

    assert_eq!(failure, None, "{loom_lock:?}");
  }
}
