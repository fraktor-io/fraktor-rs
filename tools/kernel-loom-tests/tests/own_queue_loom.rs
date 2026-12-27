// SPDX-License-Identifier: Apache-2.0

//! loom over every order of the senders, the consumer, the readers and the close of a
//! mailbox's own queue (#2416), and over the orders that the kernel's source would allow
//! without one of its memory orders. Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::explore::{explore, explore_within};
use kernel_loom_tests::own_queue::*;
use kernel_loom_tests::quiet_host::QuietHost;

define_execution_host!(QuietHost);

/// Checks that the interleavings of `model` have come to every one of `ends`: one that never
/// got there would say nothing about it.
fn has_come_to(model: &'static str, ends: &[End]) {
  for end in ends {
    assert!(has_seen(model, *end), "{model}: no envelope has ended as {end:?}");
  }
}

#[test]
fn a_look_finds_the_envelope_that_a_take_leaves() {
  assert_eq!(explore("a_look_meets_a_take", QUEUE, LeftOut::Nothing, a_look_meets_a_take), None);
}

#[test]
fn a_look_finds_the_envelope_that_a_splice_leaves() {
  assert_eq!(explore("a_look_meets_a_splice", QUEUE, LeftOut::Nothing, a_look_meets_a_splice), None);
}

#[test]
fn loom_finds_the_missed_envelope_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    for (name, model) in
      [("a_look_meets_a_take", a_look_meets_a_take as fn()), ("a_look_meets_a_splice", a_look_meets_a_splice)]
    {
      let message = explore(name, QUEUE, left_out, model).expect("loom finds the look that misses an envelope");
      let is_named =
        message.contains("a look misses the envelope that stays") || message.contains("Causality violation");
      assert!(is_named, "{name} without {left_out:?}: {message}");
    }
  }
}

#[test]
fn every_envelope_of_two_senders_ends_once() {
  let model = two_senders_meet_the_consumer_and_a_close;
  assert_eq!(explore("two_senders_meet_the_consumer_and_a_close", QUEUE, LeftOut::Nothing, model), None);
  has_come_to("two_senders_meet_the_consumer_and_a_close", &[End::Taken, End::Drained, End::Refused]);
}

#[test]
fn a_run_in_flight_loses_nothing_to_a_close() {
  assert_eq!(explore_within(Some(2), "a_close_meets_a_run", MAILBOX, LeftOut::Nothing, a_close_meets_a_run), None);
  has_come_to("a_close_meets_a_run", &[End::Taken, End::Drained, End::Left, End::Refused]);
}

#[test]
fn a_resumed_mailbox_runs_for_what_is_in_its_buffer() {
  let model = a_resume_meets_the_end_of_a_run;
  assert_eq!(explore("a_resume_meets_the_end_of_a_run", MAILBOX, LeftOut::Nothing, model), None);
}

#[test]
fn no_message_is_stranded_when_it_comes_while_a_run_ends() {
  let model = a_message_comes_while_a_run_ends;
  assert_eq!(explore_within(Some(3), "a_message_comes_while_a_run_ends", MAILBOX, LeftOut::Nothing, model), None);
}

#[test]
fn loom_finds_the_stranded_message_without_the_fences() {
  let model = a_message_comes_while_a_run_ends;
  let message = explore_within(Some(3), "a_message_comes_while_a_run_ends", MAILBOX, LeftOut::Fences, model)
    .expect("loom finds the message that nobody handles");
  assert!(message.contains("nobody runs the mailbox"), "{message}");
}

#[test]
fn an_unstash_loses_nothing_to_a_close() {
  assert_eq!(explore("an_unstash_meets_a_close", QUEUE, LeftOut::Nothing, an_unstash_meets_a_close), None);
  has_come_to("an_unstash_meets_a_close", &[End::Taken, End::Drained, End::Left, End::Refused]);
}

#[test]
fn a_borrower_loses_nothing_to_a_close() {
  assert_eq!(explore("a_close_meets_a_borrow", MAILBOX, LeftOut::Nothing, a_close_meets_a_borrow), None);
  has_come_to("a_close_meets_a_borrow", &[End::Drained, End::Left]);
}

#[test]
fn a_run_that_lends_its_consumer_loses_nothing_to_a_close() {
  assert_eq!(explore_within(Some(3), "a_close_meets_a_lend", MAILBOX, LeftOut::Nothing, a_close_meets_a_lend), None);
  has_come_to("a_close_meets_a_lend", &[End::Taken, End::Drained, End::Left]);
}

#[test]
fn a_count_is_exact_at_rest() {
  assert_eq!(explore("a_count_at_rest", QUEUE, LeftOut::Nothing, a_count_at_rest), None);
}

#[test]
fn a_count_never_misses_the_envelope_that_stays() {
  assert_eq!(explore("a_count_meets_a_take", QUEUE, LeftOut::Nothing, a_count_meets_a_take), None);
}

#[test]
fn a_count_knows_every_envelope_that_the_consumer_took() {
  let model = a_count_meets_a_send_and_a_take;
  assert_eq!(explore("a_count_meets_a_send_and_a_take", QUEUE, LeftOut::Nothing, model), None);
  has_come_to("a_count_meets_a_send_and_a_take", &[End::Taken, End::Drained]);
}
