// SPDX-License-Identifier: Apache-2.0

//! loom over every order in which a mailbox closes while a sender hands it to
//! the executor that it knows (#101). Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use fraktor_actor_port::define_execution_host;
use kernel_loom_tests::atomics::LeftOut;
use kernel_loom_tests::close_during_hand_over::{
  a_mailbox_closes_while_it_is_handed_over, a_mailbox_closes_while_it_is_handed_over_and_runs, seen, Met, WATCHED,
};
use kernel_loom_tests::explore::explore;
use kernel_loom_tests::quiet_host::QuietHost;

define_execution_host!(QuietHost);

const MEETINGS: [Met; 3] = [Met::BeforeTheRun, Met::DuringTheHandOver, Met::AfterTheHandOver];

#[test]
fn a_closed_mailbox_keeps_neither_a_run_nor_its_executor() {
  let models: [(&str, fn()); 2] = [
    ("a_mailbox_closes_while_it_is_handed_over", a_mailbox_closes_while_it_is_handed_over),
    ("a_mailbox_closes_while_it_is_handed_over_and_runs", a_mailbox_closes_while_it_is_handed_over_and_runs),
  ];
  for (name, model) in models {
    let before = MEETINGS.map(seen);
    assert_eq!(explore(name, WATCHED, LeftOut::Nothing, model), None);
    for (met, before) in MEETINGS.into_iter().zip(before) {
      assert!(seen(met) > before, "{name}: loom tries no order in which the close comes {met:?}");
    }
  }
}

/// Each of the orders is enough without the others, as [`WATCHED`] says.
#[test]
fn a_closed_mailbox_stays_empty_without_any_one_memory_order() {
  for left_out in [LeftOut::Acquire, LeftOut::Release, LeftOut::TotalOrder] {
    let failure =
      explore("a_mailbox_closes_while_it_is_handed_over", WATCHED, left_out, a_mailbox_closes_while_it_is_handed_over);

    assert_eq!(failure, None, "without {left_out:?}");
  }
}
