// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Unit tests for [`HostWaits`](super::HostWaits).

use alloc::vec::Vec;
use core::time::Duration;

use crate::io::host::{HostAnswer, HostWaits, WaitChange, WaitSide};
use crate::io::Readiness;

const SIDES: [WaitSide; 2] = [WaitSide::Read, WaitSide::Write];
const ANSWERS: [HostAnswer; 3] = [HostAnswer::Accepted, HostAnswer::Refused, HostAnswer::Missing];

fn every_readiness() -> [Readiness; 4] {
  [(false, false), (true, false), (false, true), (true, true)].map(|(read, write)| Readiness { read, write })
}

fn every_state() -> Vec<HostWaits> {
  let states = every_readiness().into_iter();
  let states: Vec<_> =
    states.flat_map(|waits| every_readiness().into_iter().map(move |held| HostWaits { waits, held })).collect();
  assert_eq!(states.len(), 16);
  states
}

/// The expression that the event queue of the kernel had before the decision moved here. `true` stands for an
/// addition.
fn former_changes(state: HostWaits) -> Vec<(WaitSide, bool)> {
  let HostWaits { waits, held } = state;
  [(WaitSide::Read, waits.read, held.read), (WaitSide::Write, waits.write, held.write)]
    .into_iter()
    .filter(|(_, is_asked, is_held)| is_asked != is_held)
    .map(|(side, is_asked, _)| (side, is_asked))
    .collect()
}

#[test]
fn changes_as_the_queue_did_for_all_states() {
  for state in every_state() {
    let changes: Vec<_> = SIDES
      .into_iter()
      .filter_map(|side| match state.change(side) {
        | WaitChange::Keep => None,
        | WaitChange::Add => Some((side, true)),
        | WaitChange::Remove => Some((side, false)),
      })
      .collect();
    assert_eq!(changes, former_changes(state), "{state:?}");
  }
}

/// The condition and the assignment that the event queue of the kernel had.
#[test]
fn notes_each_answer_as_the_queue_did() {
  for state in every_state() {
    for side in SIDES {
      for (change, is_added) in [(WaitChange::Add, true), (WaitChange::Remove, false)] {
        for answer in ANSWERS {
          let receipt = match answer {
            | HostAnswer::Accepted => Some(0),
            | HostAnswer::Refused => Some(1),
            | HostAnswer::Missing => None,
          };
          let is_left = receipt.is_none_or(|error| is_added && error != 0);
          let mut expected = state;
          match side {
            | _ if is_left => {},
            | WaitSide::Read => expected.held.read = is_added,
            | WaitSide::Write => expected.held.write = is_added,
          }
          let mut noted = state;
          assert_eq!(noted.answered(side, change, answer), is_left, "{state:?} {side:?} {change:?} {answer:?}");
          assert_eq!(noted, expected, "{state:?} {side:?} {change:?} {answer:?}");
        }
      }
    }
  }
}

#[test]
fn nothing_is_left_of_a_change_that_is_none() {
  for state in every_state() {
    for side in SIDES {
      for answer in ANSWERS {
        let mut noted = state;
        assert!(!noted.answered(side, WaitChange::Keep, answer));
        assert_eq!(noted, state);
      }
    }
  }
}

#[test]
fn asks_for_something_new_exactly_when_it_differs() {
  for state in every_state() {
    for waits in every_readiness() {
      let mut asked = state;
      assert_eq!(asked.ask(waits), waits != state.waits, "{state:?} {waits:?}");
      assert_eq!(asked, HostWaits { waits, held: state.held });
    }
  }
}

#[test]
fn a_side_that_is_ready_ends_and_the_other_one_stays() {
  for state in every_state() {
    let (mut read, mut write) = (state, state);
    read.ready(WaitSide::Read);
    write.ready(WaitSide::Write);
    let rest = |of: Readiness| (Readiness { read: false, ..of }, Readiness { write: false, ..of });
    let (waits, held) = (rest(state.waits), rest(state.held));
    assert_eq!(read, HostWaits { waits: waits.0, held: held.0 });
    assert_eq!(write, HostWaits { waits: waits.1, held: held.1 });
  }
}

#[test]
fn looks_again_within_ten_milliseconds_while_a_change_is_left() {
  let limits = [0, 9_999_999, 10_000_000, 10_000_001].map(Duration::from_nanos).into_iter().chain([Duration::MAX]);
  for limit in limits {
    assert_eq!(HostWaits::longest(limit, true), limit.min(Duration::from_millis(10)));
    assert_eq!(HostWaits::longest(limit, false), limit);
  }
}
