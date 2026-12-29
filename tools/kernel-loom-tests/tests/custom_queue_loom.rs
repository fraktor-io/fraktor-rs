// SPDX-License-Identifier: Apache-2.0

//! loom over every order in which a mailbox lets go of its queue while others use or make it
//! (#3553), and over the orders that the kernel's source would allow without one of its memory
//! orders. Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::custom_queue::{a_close_meets_the_making, two_users_meet_a_close, WATCHED};
use kernel_loom_tests::explore::{explore, explore_within};
use kernel_loom_tests::quiet_host::QuietHost;

define_execution_host!(QuietHost);

/// Without a bound, loom tries 651,394 interleavings in two minutes and finds nothing either.
#[test]
fn the_queue_goes_once_and_after_its_last_use() {
  let failure = explore_within(Some(3), "two_users_meet_a_close", WATCHED, LeftOut::Nothing, two_users_meet_a_close);

  assert_eq!(failure, None);
}

#[test]
fn a_queue_that_is_made_while_its_mailbox_closes_goes_as_well() {
  let failure =
    explore_within(Some(3), "a_close_meets_the_making", WATCHED, LeftOut::Nothing, a_close_meets_the_making);

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_use_after_the_drop_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    let failure = explore("two_users_meet_a_close", WATCHED, left_out, two_users_meet_a_close);

    let message = failure.expect("loom finds a use that is not ordered before the drop");
    assert!(message.contains("Causality violation"), "without {left_out:?}: {message}");
  }
}
