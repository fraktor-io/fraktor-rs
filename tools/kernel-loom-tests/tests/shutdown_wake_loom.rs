// SPDX-License-Identifier: Apache-2.0

//! loom over every order of a coordinated shutdown's run and a wake of its
//! task from another thread (#1229, #1286). Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fraktor_actor_port::{ExecutionHost, PanicPayload, WakeSignal};
use kernel_loom_tests::loom_lock_factory::LoomLock;
use kernel_loom_tests::shutdown_wake::{self, Version};

/// The host of the model. The shutdown neither waits on a signal nor reads
/// the clock, and the host names no context.
use fraktor_actor_port::define_execution_host;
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
    None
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
  println!(
    "{name} on {:?}: {} interleavings, {:?}",
    LoomLock::in_use(),
    iterations.load(Ordering::Relaxed),
    started.elapsed()
  );
  outcome.err().map(|payload| {
    payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
      .unwrap_or_default()
  })
}

#[test]
fn the_run_ends_in_every_order_of_its_driving_and_a_wake_from_another_thread() {
  for lock in LoomLock::SOUND {
    let failure = lock.run(|| {
      explore("complete_a_task_while_the_run_is_driven(Current)", || {
        shutdown_wake::complete_a_task_while_the_run_is_driven(Version::Current);
      })
    });

    assert_eq!(failure, None, "{lock:?}");
  }
}

#[test]
fn loom_finds_the_wake_under_the_lock_of_1229() {
  for lock in LoomLock::SOUND {
    let failure = lock.run(|| {
      explore("complete_a_task_while_the_run_is_driven(WakeUnderTheLock)", || {
        shutdown_wake::complete_a_task_while_the_run_is_driven(Version::WakeUnderTheLock);
      })
    });

    let message =
      failure.expect("loom finds the order in which the wake drives the run and polls on the waking thread");
    assert!(message.contains("the wake polls under the lock its own thread holds"), "{lock:?}: {message}");
  }
}
