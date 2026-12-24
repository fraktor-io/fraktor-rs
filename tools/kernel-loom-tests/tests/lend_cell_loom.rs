// SPDX-License-Identifier: Apache-2.0

//! loom over every order of the readers and the taker of a cell that lends
//! its value (#2535), and over the orders that the kernel's source would allow
//! without one of its memory orders. Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use core::mem;
use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_port::{define_execution_host, ExecutionHost, PanicPayload, WakeSignal};
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::explore::{explore, explore_within};
use kernel_loom_tests::lend_cell::{a_reader_waits_for_another, readers_meet_a_taker, WATCHED};
use loom::sync::{Condvar, Mutex};

/// A signal on loom's condition variable, whose waits end only by a raise.
#[derive(Default)]
struct LoomSignal {
  raised: Mutex<bool>,
  wakeup: Condvar,
}

impl WakeSignal for LoomSignal {
  fn notify(&self) {
    *self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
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

struct SignalHost;

impl ExecutionHost for SignalHost {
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

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(LoomSignal::default()))
  }
}

define_execution_host!(SignalHost);

#[test]
fn one_context_at_a_time_has_the_value_and_one_takes_it() {
  let failure = explore("readers_meet_a_taker", WATCHED, LeftOut::Nothing, readers_meet_a_taker::<1>);

  assert_eq!(failure, None);
}

// The list compares the addresses of its nodes. With more preemptions, a node
// at the address of one that was freed changes what loom has seen before, and
// loom gives up on a model that does not repeat itself.
#[test]
fn two_readers_and_a_taker_have_the_value_one_after_the_other() {
  let model = readers_meet_a_taker::<2>;
  let failure = explore_within(Some(2), "readers_meet_a_taker", WATCHED, LeftOut::Nothing, model);

  assert_eq!(failure, None);
}

#[test]
fn a_reader_that_waits_is_woken() {
  let failure = explore("a_reader_waits_for_another", WATCHED, LeftOut::Nothing, a_reader_waits_for_another);

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_two_contexts_at_the_value_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    let failure = explore("readers_meet_a_taker", WATCHED, left_out, readers_meet_a_taker::<1>);

    let message = failure.expect("loom finds two uses of the value that nothing orders");
    assert!(message.contains("Causality violation"), "without {left_out:?}: {message}");
  }
}

#[test]
fn loom_finds_the_lost_wake_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    let failure = explore("a_reader_waits_for_another", WATCHED, left_out, a_reader_waits_for_another);

    let message = failure.expect("loom finds a reader that sleeps though the value is free");
    assert!(message.contains("deadlock"), "without {left_out:?}: {message}");
  }
}
