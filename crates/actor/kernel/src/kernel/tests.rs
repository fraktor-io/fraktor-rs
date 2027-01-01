// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

mod allocation_counter;
mod bombs;
mod channel_boundary;
mod condition_one_clones_mbt_test;
mod condvar_signal;
mod deadline;
mod failing_reports;
#[cfg(feature = "test-support")]
mod held_payloads;
mod lock_probe;
mod mbt_support_test;
mod no_system;
mod ownership;
mod rival_locks;
mod running_clock;
mod section_locks;
mod sender_thread_trampoline;
mod silent_boundary;
mod standard_out;
mod std_lock_factory;
#[cfg(feature = "test-support")]
mod stepped_actor;
mod unwind_catcher;
#[cfg(feature = "blocking-api")]
mod wait_hook;

pub(crate) use allocation_counter::{measure_allocations, AllocationCounts};
pub(crate) use bombs::{in_a_child_process, Bomb, Bombs};
pub(crate) use channel_boundary::ChannelBoundary;
pub(crate) use condvar_signal::CondvarSignal;
pub(crate) use deadline::finishes_within;
pub(crate) use failing_reports::{report_that_leaves, FailingReports, REPORT_OF_REFUSAL};
#[cfg(feature = "test-support")]
pub(crate) use held_payloads::{Held, HeldPayloads};
pub(crate) use lock_probe::LockProbe;
pub(crate) use mbt_support_test::{
  assert_all_rejected, assert_rejects_broken_runs, assert_rejects_cached_mutants, assert_rejects_mutants,
  assert_rejects_mutants_at, assert_rejects_mutants_at_with_start, assert_rejects_mutants_with_main_and_start,
  assert_rejects_mutants_with_start, assert_rejects_run_mutants, named_mbt_config, pick_bool, pick_enum, pick_i64,
  pick_value, rejected_as_named, rejected_as_named_with_start, replay_mbt, replay_mbt_in, resolve_seed, run_mbt,
  run_mbt_with_step, BrokenRun, ModelEntry, RunMutant, TraceMutant, UncheckedSpec,
};
pub(crate) use no_system::NoSystem;
pub(crate) use rival_locks::{Rival, RivalLocks};
pub(crate) use running_clock::RunningClock;
pub(crate) use section_locks::{at_every_place, step_by_step, SectionLocks, Steps};
pub(crate) use sender_thread_trampoline::SenderThreadTrampoline;
pub(crate) use silent_boundary::SilentBoundary;
pub(crate) use standard_out::capture_standard_out;
pub(crate) use std_lock_factory::StdLockFactory;
#[cfg(feature = "test-support")]
pub(crate) use stepped_actor::SteppedActor;
pub(crate) use unwind_catcher::UnwindCatcher;
#[cfg(feature = "blocking-api")]
pub(crate) use wait_hook::{with_wait_hook, WaitHook};

use core::time::Duration;
use std::env;
use std::thread;

use fraktor_actor_port::PanicPayload;

use crate::kernel::drop_one_by_one::DropOneByOne;

/// What went wrong while the real queue of an attached actor was built and took over.
pub(crate) struct Moved {
  /// What the queue factory threw, for the actor's `Create` to raise
  /// (`RepointableActorRef.scala:115-121`).
  pub(crate) creation_failure: DropOneByOne<Option<PanicPayload>>,
  /// What the report of a failed send threw, which ended the move
  /// (`RepointableActorRef.scala:129-131,241-249`).
  pub(crate) broken_by: DropOneByOne<Option<PanicPayload>>,
}

impl Moved {
  pub(crate) fn new(creation_failure: Option<PanicPayload>, moved: Result<(), PanicPayload>) -> Self {
    Self { creation_failure: DropOneByOne(creation_failure), broken_by: DropOneByOne(moved.err()) }
  }
}

pub(crate) fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

/// Runs `test` on a host that answers `Some(usize::MAX)`, the number that names
/// no context (`ExecutionHost::context_id`).
pub(crate) fn on_a_host_that_answers_usize_max(test: impl FnOnce() + Send + 'static) {
  spawn_on_a_host_that_answers_usize_max(test).join().expect("the test passes on the host");
}

/// Starts `body` on a thread for which `tools/kernel-test-host` answers
/// `Some(usize::MAX)`. The host knows the thread by its name.
pub(crate) fn spawn_on_a_host_that_answers_usize_max<T: Send + 'static>(
  body: impl FnOnce() -> T + Send + 'static,
) -> thread::JoinHandle<T> {
  thread::Builder::new().name("answers-usize-max".into()).spawn(body).expect("a thread starts")
}
