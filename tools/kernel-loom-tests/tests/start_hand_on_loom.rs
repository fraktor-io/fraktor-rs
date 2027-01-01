// SPDX-License-Identifier: Apache-2.0

//! loom over every order in which a sender meets the start of an attached actor that hands on
//! what has waited (#3969). Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::explore;
use kernel_loom_tests::reentrant_wait::WaitingHost;
use kernel_loom_tests::start_hand_on::{
  a_late_message_meets_the_hand_on, a_message_meets_a_start_with_nothing_waiting, a_message_meets_the_hand_on,
  a_sender_asks_behind_the_lock, a_sender_asks_behind_the_lock_of_a_start_with_nothing_waiting,
  a_system_message_meets_a_start_with_nothing_waiting, a_system_message_meets_the_hand_on,
};
use kernel_loom_tests::system_list::MAILBOX;

define_execution_host!(WaitingHost);

fn explore(name: &str, model: fn()) -> Option<String> {
  explore::explore(name, MAILBOX, LeftOut::Nothing, model)
}

#[test]
fn no_sender_is_at_the_queue_or_asks_for_a_run_while_the_start_hands_on() {
  assert_eq!(explore("a_message_meets_the_hand_on", a_message_meets_the_hand_on), None);
}

#[test]
fn a_sender_whose_limit_runs_out_leaves_nothing_behind() {
  assert_eq!(explore("a_late_message_meets_the_hand_on", a_late_message_meets_the_hand_on), None);
}

#[test]
fn a_system_message_waits_for_the_start_without_a_limit() {
  assert_eq!(explore("a_system_message_meets_the_hand_on", a_system_message_meets_the_hand_on), None);
}

#[test]
fn loom_finds_the_run_that_a_sender_asks_for_behind_the_lock() {
  let failure = explore("a_sender_asks_behind_the_lock", a_sender_asks_behind_the_lock);

  let message = failure.expect("loom finds the order in which the start begins between the two steps");
  assert!(message.contains("a sender asks for a run while the start hands on"), "{message}");
}

#[test]
fn nobody_loses_what_comes_as_a_start_finds_nothing_to_hand_on() {
  let models: [(&str, fn()); 3] = [
    ("a_message_meets_a_start_with_nothing_waiting", a_message_meets_a_start_with_nothing_waiting),
    (
      "a_sender_asks_behind_the_lock_of_a_start_with_nothing_waiting",
      a_sender_asks_behind_the_lock_of_a_start_with_nothing_waiting,
    ),
    ("a_system_message_meets_a_start_with_nothing_waiting", a_system_message_meets_a_start_with_nothing_waiting),
  ];
  for (name, model) in models {
    assert_eq!(explore(name, model), None);
  }
}
