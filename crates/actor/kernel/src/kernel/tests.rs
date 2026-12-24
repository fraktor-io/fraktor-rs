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

mod channel_boundary;
mod condition_one_clones_mbt_test;
mod condvar_signal;
mod deadline;
#[cfg(feature = "test-support")]
mod held_payloads;
mod lock_probe;
#[cfg(feature = "blocking-api")]
mod manual_ask_timer;
mod mbt_support_test;
mod ownership;
mod rival_locks;
mod section_locks;
mod sender_thread_trampoline;
mod std_lock_factory;
#[cfg(feature = "test-support")]
mod stepped_actor;
mod unwind_catcher;

pub(crate) use channel_boundary::ChannelBoundary;
pub(crate) use condvar_signal::CondvarSignal;
pub(crate) use deadline::finishes_within;
#[cfg(feature = "test-support")]
pub(crate) use held_payloads::{Held, HeldPayloads};
pub(crate) use lock_probe::LockProbe;
#[cfg(feature = "blocking-api")]
pub(crate) use manual_ask_timer::{
  advance_manual_clock, armed_decisions, decide_due_decisions, manual_deadline, retire_manual_decisions,
  run_due_decisions, sync_manual_clock_to_host, MANUAL_ASK_TIMER,
};
pub(crate) use mbt_support_test::{
  assert_all_rejected, assert_rejects_mutants, assert_rejects_mutants_at, assert_rejects_mutants_at_with_start,
  assert_rejects_mutants_with_main_and_start, assert_rejects_mutants_with_start, assert_rejects_run_mutants,
  named_mbt_config, pick_bool, pick_enum, pick_i64, pick_value, rejected_as_named, rejected_as_named_with_start,
  replay_mbt, resolve_seed, run_mbt, run_mbt_with_step, ModelEntry, RunMutant, TraceMutant,
};
pub(crate) use rival_locks::{Rival, RivalLocks};
pub(crate) use section_locks::{at_every_place, step_by_step, SectionLocks, Steps};
pub(crate) use sender_thread_trampoline::SenderThreadTrampoline;
pub(crate) use std_lock_factory::StdLockFactory;
#[cfg(feature = "test-support")]
pub(crate) use stepped_actor::SteppedActor;
pub(crate) use unwind_catcher::UnwindCatcher;

use core::time::Duration;
use std::env;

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
