// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::{PollEnd, RunPhase};

const PHASES: [RunPhase; 5] =
  [RunPhase::Waiting, RunPhase::Scheduled, RunPhase::Polling, RunPhase::Woken, RunPhase::Ended];

#[test]
fn only_a_wake_of_waiting_work_hands_a_poll_over() {
  for phase in PHASES {
    assert_eq!(phase.on_wake().1, phase == RunPhase::Waiting, "{phase:?}");
  }
  assert_eq!(RunPhase::Waiting.on_wake().0, RunPhase::Scheduled);
  assert_eq!(RunPhase::Scheduled.on_wake().0, RunPhase::Scheduled);
}

#[test]
fn only_a_poll_that_was_handed_over_polls() {
  for phase in PHASES {
    assert_eq!(phase.on_poll_begins().1, phase == RunPhase::Scheduled, "{phase:?}");
  }
  assert_eq!(RunPhase::Scheduled.on_poll_begins().0, RunPhase::Polling);
}

#[test]
fn a_wake_during_a_poll_is_kept_for_the_end_of_it() {
  let (woken, hands_over) = RunPhase::Polling.on_wake();
  assert!(!hands_over);
  assert_eq!(woken.on_wake(), (woken, false));
  assert_eq!(woken.on_poll_pends(), (RunPhase::Scheduled, PollEnd::Again));
}

#[test]
fn a_poll_without_a_wake_leaves_the_work_waiting() {
  assert_eq!(RunPhase::Polling.on_poll_pends(), (RunPhase::Waiting, PollEnd::Wait));
}

#[test]
fn a_later_wake_replaces_a_poll_that_was_lost() {
  let waiting = RunPhase::Scheduled.on_turn_lost();
  assert_eq!(waiting.on_wake(), (RunPhase::Scheduled, true));
  for phase in PHASES.into_iter().filter(|phase| *phase != RunPhase::Scheduled) {
    assert_eq!(phase.on_turn_lost(), phase, "nothing was handed over");
  }
}

/// Whoever ends the work lets it go once: at once, or as the poll that has it ends.
#[test]
fn work_that_ends_is_let_go_once_and_never_polled_again() {
  for phase in PHASES {
    let (ended, releases) = phase.on_release();
    let polls = matches!(phase, RunPhase::Polling | RunPhase::Woken);
    assert_eq!(ended, RunPhase::Ended, "{phase:?}");
    assert_eq!(releases, !polls && phase != RunPhase::Ended, "{phase:?}");
  }
  let ended = RunPhase::Ended;
  assert_eq!(ended.on_poll_pends(), (ended, PollEnd::Release));
  assert_eq!(ended.on_wake(), (ended, false));
  assert_eq!(ended.on_poll_begins(), (ended, false));
  for phase in PHASES.into_iter().filter(|phase| *phase != ended) {
    assert_ne!(phase.on_poll_pends().1, PollEnd::Release, "{phase:?}");
  }
}
