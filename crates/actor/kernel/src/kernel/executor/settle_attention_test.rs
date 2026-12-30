// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

use super::SettleAttention;

/// What a context reads: whether a caller sleeps, and whether the system was
/// told to end.
fn seen(attention: &SettleAttention) -> (bool, bool) {
  (attention.has_sleepers(), attention.is_end_raised())
}

#[test]
fn a_new_system_has_no_sleeping_caller_and_was_not_told_to_end() {
  assert_eq!(seen(&SettleAttention::new()), (false, false));
}

#[test]
fn the_sleepers_come_and_go_and_leave_the_end_alone() {
  for is_ending in [false, true] {
    let attention = SettleAttention::new();
    if is_ending {
      attention.raise_end();
    }

    for sleeps in [true, true, false, false, true] {
      attention.set_sleepers(sleeps);

      assert_eq!(seen(&attention), (sleeps, is_ending));
    }
  }
}

/// Telling a system to end twice is one end, and nothing takes the word back
/// (`ActorSystem.scala:1120-1135`).
#[test]
fn a_raised_end_stays_and_leaves_the_sleepers_alone() {
  for sleeps in [false, true] {
    let attention = SettleAttention::new();
    attention.set_sleepers(sleeps);

    for _ in 0..2 {
      attention.raise_end();

      assert_eq!(seen(&attention), (sleeps, true));
    }
  }
}
