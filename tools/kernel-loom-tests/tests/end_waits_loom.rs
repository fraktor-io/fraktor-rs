// SPDX-License-Identifier: Apache-2.0

//! loom over every order of a caller that goes to sleep until the end of a
//! system against the threads that make the changes it waits for (#2480), and
//! over the orders that the kernel's source would allow without one of its
//! memory orders. Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::end_waits::{self, WATCHED};
use kernel_loom_tests::explore::explore_within;
use kernel_loom_tests::quiet_host::QuietHost;

define_execution_host!(QuietHost);

/// A model by its name, and how often at most loom takes the processor from a
/// thread that could go on. loom tries every order of the models with two
/// threads. Those with three have millions of orders, so it tries the ones
/// with up to four such switches.
type Model = (&'static str, Option<usize>, fn());

const THE_LAST_WORK_ENDS: Model = ("the_last_work_ends", None, end_waits::the_last_work_ends);
const A_POST_REACHES_THE_BOUNDARY: Model =
  ("a_post_reaches_the_boundary", None, end_waits::a_post_reaches_the_boundary);
const A_CALL_ENDS_BESIDE_THE_LAST_WORK: Model =
  ("a_call_ends_beside_the_last_work", Some(4), end_waits::a_call_ends_beside_the_last_work);
const THE_END_COMPLETES_BESIDE_THE_LAST_WORK: Model =
  ("the_end_completes_beside_the_last_work", Some(4), end_waits::the_end_completes_beside_the_last_work);
const THE_END_CLOSES_WITHOUT_A_COMPLETION_BESIDE_THE_LAST_WORK: Model = (
  "the_end_closes_without_a_completion_beside_the_last_work",
  Some(4),
  end_waits::the_end_closes_without_a_completion_beside_the_last_work,
);
const A_RUN_ENDS_BESIDE_THE_REQUEST_TO_END: Model =
  ("a_run_ends_beside_the_request_to_end", None, end_waits::a_run_ends_beside_the_request_to_end);
const A_SENDER_GIVES_ITS_PLACE_BACK_BESIDE_THE_REQUEST_TO_END: Model = (
  "a_sender_gives_its_place_back_beside_the_request_to_end",
  None,
  end_waits::a_sender_gives_its_place_back_beside_the_request_to_end,
);

/// Returns the message of the failure that loom finds in `model` without the
/// orders that `left_out` names.
fn failure_of((name, preemptions, model): Model, left_out: LeftOut) -> Option<String> {
  explore_within(preemptions, name, WATCHED, left_out, model)
}

#[test]
fn a_caller_that_goes_to_sleep_hears_of_every_change() {
  for model in [
    THE_LAST_WORK_ENDS,
    A_POST_REACHES_THE_BOUNDARY,
    A_CALL_ENDS_BESIDE_THE_LAST_WORK,
    THE_END_COMPLETES_BESIDE_THE_LAST_WORK,
    THE_END_CLOSES_WITHOUT_A_COMPLETION_BESIDE_THE_LAST_WORK,
  ] {
    assert_eq!(failure_of(model, LeftOut::Nothing), None, "{}", model.0);
  }
}

#[test]
fn loom_finds_the_caller_that_nobody_wakes_without_one_order_of_all_seq_cst_accesses() {
  for model in [THE_LAST_WORK_ENDS, A_CALL_ENDS_BESIDE_THE_LAST_WORK] {
    let failure = failure_of(model, LeftOut::TotalOrder);

    let message = failure.expect("loom finds the order in which neither side sees the other");
    assert!(message.contains("deadlock"), "{}: {message}", model.0);
  }
}

#[test]
fn loom_finds_the_caller_that_nobody_wakes_without_the_fences() {
  for model in [THE_LAST_WORK_ENDS, A_POST_REACHES_THE_BOUNDARY, A_CALL_ENDS_BESIDE_THE_LAST_WORK] {
    let failure = failure_of(model, LeftOut::Fences);

    let message = failure.expect("loom finds the order in which neither side sees the other");
    assert!(message.contains("deadlock"), "{}: {message}", model.0);
  }
}

#[test]
fn whoever_gives_its_place_back_finds_the_end_that_has_counted_it() {
  for model in [A_RUN_ENDS_BESIDE_THE_REQUEST_TO_END, A_SENDER_GIVES_ITS_PLACE_BACK_BESIDE_THE_REQUEST_TO_END] {
    assert_eq!(failure_of(model, LeftOut::Nothing), None, "{}", model.0);
  }
}

#[test]
fn loom_finds_the_context_that_misses_the_end_without_one_order_of_all_seq_cst_accesses() {
  for model in [A_RUN_ENDS_BESIDE_THE_REQUEST_TO_END, A_SENDER_GIVES_ITS_PLACE_BACK_BESIDE_THE_REQUEST_TO_END] {
    let failure = failure_of(model, LeftOut::TotalOrder);

    let message = failure.expect("loom finds the order in which neither side sees the other");
    assert!(message.contains("the end counts a context that does not find the end"), "{}: {message}", model.0);
  }
}
