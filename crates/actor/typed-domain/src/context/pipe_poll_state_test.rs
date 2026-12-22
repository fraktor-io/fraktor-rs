// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::PipePollState;
use crate::context::PipePollEnd;

const STATES: [PipePollState; 5] =
  [PipePollState::Idle, PipePollState::Scheduled, PipePollState::Polling, PipePollState::Notified, PipePollState::Done];

#[test]
fn only_an_idle_poller_hands_a_run_over_on_a_wake() {
  for state in STATES {
    assert_eq!(state.on_wake().1, state == PipePollState::Idle, "{state:?}");
  }
  assert_eq!(PipePollState::Idle.on_wake().0, PipePollState::Scheduled);
}

#[test]
fn a_wake_while_a_run_is_outstanding_changes_nothing() {
  assert_eq!(PipePollState::Scheduled.on_wake(), (PipePollState::Scheduled, false));
}

#[test]
fn only_a_scheduled_run_polls() {
  for state in STATES {
    assert_eq!(state.on_poll_start().1, state == PipePollState::Scheduled, "{state:?}");
  }
  assert_eq!(PipePollState::Scheduled.on_poll_start().0, PipePollState::Polling);
}

#[test]
fn a_wake_during_a_poll_hands_another_run_over() {
  let (woken, schedules) = PipePollState::Polling.on_wake();
  assert_eq!((woken, schedules), (PipePollState::Notified, false));
  assert_eq!(woken.on_wake(), (PipePollState::Notified, false));
  assert_eq!(woken.on_poll_end(false), (PipePollState::Scheduled, true));
}

#[test]
fn a_pending_poll_without_a_wake_waits() {
  assert_eq!(PipePollState::Polling.on_poll_end(false), (PipePollState::Idle, false));
}

#[test]
fn a_ready_future_is_done_and_stays_done() {
  for state in [PipePollState::Polling, PipePollState::Notified] {
    assert_eq!(state.on_poll_end(true), (PipePollState::Done, false));
  }
  assert_eq!(PipePollState::Done.on_wake(), (PipePollState::Done, false));
  assert_eq!(PipePollState::Done.on_poll_start(), (PipePollState::Done, false));
}

#[test]
fn a_dropped_run_leaves_the_poller_done_and_releases_the_future() {
  for state in STATES {
    assert_eq!(state.on_run_dropped().1, state == PipePollState::Scheduled, "{state:?}");
  }
  assert_eq!(PipePollState::Scheduled.on_run_dropped().0, PipePollState::Done);
}

#[test]
fn a_system_stop_leaves_every_poller_done() {
  for state in STATES {
    assert_eq!(state.on_system_stop().0, PipePollState::Done, "{state:?}");
  }
}

#[test]
fn a_system_stop_releases_now_only_a_future_that_is_not_being_polled() {
  for state in STATES {
    let releases = matches!(state, PipePollState::Idle | PipePollState::Scheduled);
    assert_eq!(state.on_system_stop().1, releases, "{state:?}");
  }
  assert_eq!(PipePollState::Done.on_poll_end(false), (PipePollState::Done, false));
}

#[test]
fn a_pending_poll_releases_only_when_the_poller_was_stopped_during_it() {
  for state in STATES {
    let (_, end) = state.on_pending_poll_end();
    assert_eq!(end == PipePollEnd::Release, state == PipePollState::Done, "{state:?}");
  }
  let stopped = PipePollState::Polling.on_system_stop().0;
  assert_eq!(stopped.on_pending_poll_end(), (PipePollState::Done, PipePollEnd::Release));
}

#[test]
fn a_pending_poll_end_moves_as_on_poll_end_does() {
  for state in STATES {
    let (next, end) = state.on_pending_poll_end();
    let (expected, again) = state.on_poll_end(false);
    assert_eq!(next, expected, "{state:?}");
    assert_eq!(end == PipePollEnd::Again, again, "{state:?}");
  }
}
