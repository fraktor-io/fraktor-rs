// SPDX-License-Identifier: Apache-2.0

//! loom over every order in which contexts wait for the kernel's re-entrant
//! lock while its holder lets it go (#2535). Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::explore;
use kernel_loom_tests::reentrant_wait::{
  a_holder_suspends_the_lock, a_holder_unwinds, a_limit_runs_out_while_the_holder_leaves,
  a_wait_unwinds_beside_another_one, two_contexts_count, Raises, WaitingHost,
};

define_execution_host!(WaitingHost);

/// Runs `model` as it is. What it does under loom are its locks and its
/// signals, so it watches no atomic of the kernel.
fn explore(name: &str, model: fn()) -> Option<String> {
  explore::explore(name, &[], LeftOut::Nothing, model)
}

#[test]
fn one_context_holds_the_lock_at_a_time_and_the_other_one_gets_it_next() {
  assert_eq!(explore("two_contexts_count", || two_contexts_count(Raises::Arrive)), None);
}

#[test]
fn a_wait_that_ends_by_its_limit_does_not_keep_a_raise() {
  assert_eq!(explore("a_limit_runs_out_while_the_holder_leaves", a_limit_runs_out_while_the_holder_leaves), None);
}

#[test]
fn a_waiting_context_goes_on_when_the_holder_unwinds() {
  assert_eq!(explore("a_holder_unwinds", a_holder_unwinds), None);
}

#[test]
fn a_holder_takes_back_every_level_that_it_suspended() {
  assert_eq!(explore("a_holder_suspends_the_lock", a_holder_suspends_the_lock), None);
}

#[test]
fn a_wait_that_unwinds_passes_its_raise_on() {
  assert_eq!(explore("a_wait_unwinds_beside_another_one", a_wait_unwinds_beside_another_one), None);
}

#[test]
fn loom_finds_the_context_that_nobody_raises() {
  let failure = explore("two_contexts_count, raises lost", || two_contexts_count(Raises::GetLost));

  let message = failure.expect("loom finds the order in which the other context sleeps before the holder leaves");
  assert!(message.contains("deadlock"), "the context sleeps on a signal that nobody raises: {message}");
}
