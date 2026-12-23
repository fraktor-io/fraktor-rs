// SPDX-License-Identifier: Apache-2.0

//! loom over every order of two threads that set a slot and one that reads it
//! (#2535), and over the orders that the kernel's source would allow without
//! one of its memory orders. Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::explore::explore;
use kernel_loom_tests::quiet_host::QuietHost;
use kernel_loom_tests::set_once::{two_setters_meet_a_reader, WATCHED};

define_execution_host!(QuietHost);

#[test]
fn one_setter_wins_and_whoever_finds_its_value_finds_it_finished() {
  let failure = explore("two_setters_meet_a_reader", WATCHED, LeftOut::Nothing, two_setters_meet_a_reader);

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_unfinished_value_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    let failure = explore("two_setters_meet_a_reader", WATCHED, left_out, two_setters_meet_a_reader);

    let message = failure.expect("loom finds a read that is not ordered after the making of the value");
    assert!(message.contains("Causality violation"), "without {left_out:?}: {message}");
  }
}
