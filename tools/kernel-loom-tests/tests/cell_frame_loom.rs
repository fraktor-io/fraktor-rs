// SPDX-License-Identifier: Apache-2.0

//! loom over every order in which runs count the frames of a cell while other
//! contexts look at the count (#2378), and over the orders that the kernel's
//! source would allow without one of its memory orders or without the
//! hand-over of the cell. Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::cell_frame::{
  a_context_looks_at_a_run, runs_hand_the_cell_over, two_contexts_count_at_once, NamingHost, WATCHED, WATCHED_COUNT,
};
use kernel_loom_tests::explore::explore;

define_execution_host!(NamingHost);

#[test]
fn runs_that_hand_the_cell_over_lose_no_frame() {
  let failure = explore("runs_hand_the_cell_over", WATCHED, LeftOut::Nothing, runs_hand_the_cell_over);

  assert_eq!(failure, None);
}

#[test]
fn whoever_finds_a_frame_finds_what_came_before_it() {
  let failure = explore("a_context_looks_at_a_run", WATCHED_COUNT, LeftOut::Nothing, a_context_looks_at_a_run);

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_unordered_look_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    let failure = explore("a_context_looks_at_a_run", WATCHED_COUNT, left_out, a_context_looks_at_a_run);

    let message = failure.expect("loom finds a look that is not ordered after the begin of the run");
    assert!(message.contains("Causality violation"), "without {left_out:?}: {message}");
  }
}

#[test]
fn loom_finds_the_lost_frame_of_two_writers() {
  let failure = explore("two_contexts_count_at_once", WATCHED_COUNT, LeftOut::Nothing, two_contexts_count_at_once);

  let message = failure.expect("loom finds an update that overwrites another one");
  assert!(message.contains("a frame is left over"), "two contexts write the count: {message}");
}
