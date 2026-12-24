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

//! Unit tests for [`BubbleWalkerState`](super::BubbleWalkerState).

use crate::actor::actor_ref_provider::{BubbleWalkerAction, BubbleWalkerState};
use crate::dispatch::mailbox::ClosedSystemMessageKind;

const KINDS: [ClosedSystemMessageKind; 10] = [
  ClosedSystemMessageKind::Create,
  ClosedSystemMessageKind::Suspend,
  ClosedSystemMessageKind::Resume,
  ClosedSystemMessageKind::Recreate,
  ClosedSystemMessageKind::Failed,
  ClosedSystemMessageKind::Terminate,
  ClosedSystemMessageKind::Supervise,
  ClosedSystemMessageKind::Watch,
  ClosedSystemMessageKind::Unwatch,
  ClosedSystemMessageKind::DeathWatchNotification,
];

#[test]
fn the_end_of_the_root_completes_the_termination() {
  assert_eq!(
    BubbleWalkerState::Walking.receive(ClosedSystemMessageKind::DeathWatchNotification),
    (BubbleWalkerState::Ended, BubbleWalkerAction::CompleteTermination)
  );
}

#[test]
fn a_failure_of_the_root_stops_it_and_completes_nothing() {
  let (failed, action) = BubbleWalkerState::Walking.receive(ClosedSystemMessageKind::Failed);
  assert_eq!((failed, action), (BubbleWalkerState::Failed, BubbleWalkerAction::StopRoot));
  assert_eq!(
    failed.receive(ClosedSystemMessageKind::DeathWatchNotification),
    (BubbleWalkerState::Failed, BubbleWalkerAction::Ignore),
    "the end that follows the failure"
  );
}

#[test]
fn a_walker_that_walks_no_more_ignores_every_message() {
  for state in [BubbleWalkerState::Ended, BubbleWalkerState::Failed] {
    assert!(!state.is_walking());
    for kind in KINDS {
      assert_eq!(state.receive(kind), (state, BubbleWalkerAction::Ignore), "{state:?} takes {kind:?}");
    }
  }
}

#[test]
fn the_other_messages_leave_the_walker_walking() {
  let deciding = [ClosedSystemMessageKind::Failed, ClosedSystemMessageKind::DeathWatchNotification];
  for kind in KINDS.into_iter().filter(|kind| !deciding.contains(kind)) {
    let expected = match kind {
      | ClosedSystemMessageKind::Supervise => BubbleWalkerAction::Ignore,
      | _ => BubbleWalkerAction::ReportUnexpected,
    };
    let (next, action) = BubbleWalkerState::Walking.receive(kind);
    assert!(next.is_walking(), "{kind:?}");
    assert_eq!(action, expected, "{kind:?}");
  }
}
