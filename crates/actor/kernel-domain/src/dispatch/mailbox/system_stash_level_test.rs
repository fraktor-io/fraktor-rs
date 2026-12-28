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

use super::{ClosedSystemMessageKind as Kind, SystemStashLevel as Level};

const LEVELS: [Level; 3] = [Level::Default, Level::Suspended, Level::WaitingForChildren];

/// Every kind, with whether Pekko marks it `StashWhenFailed` and
/// `StashWhenWaitingForChildren` (`sysmsg/SystemMessage.scala:222-287`).
const KINDS: [(Kind, bool, bool); 10] = [
  (Kind::Create, false, false),
  (Kind::Suspend, false, true),
  (Kind::Resume, false, true),
  (Kind::Recreate, false, true),
  (Kind::Failed, true, true),
  (Kind::Terminate, false, false),
  (Kind::Supervise, false, false),
  (Kind::Watch, false, false),
  (Kind::Unwatch, false, false),
  (Kind::DeathWatchNotification, false, false),
];

/// `calculateState` (`ActorCell.scala:501-504`): the wait for children goes
/// before the suspend.
#[test]
fn the_level_follows_the_wait_for_children_and_then_the_suspend() {
  for (waits_for_children, mailbox_suspended, level) in [
    (false, false, Level::Default),
    (false, true, Level::Suspended),
    (true, false, Level::WaitingForChildren),
    (true, true, Level::WaitingForChildren),
  ] {
    assert_eq!(Level::new(waits_for_children, mailbox_suspended), level, "{waits_for_children} {mailbox_suspended}");
  }
}

/// `shouldStash` (`ActorCell.scala:515-520`), for each level and each kind.
#[test]
fn a_level_stashes_the_kinds_that_carry_its_marker() {
  for (kind, when_failed, when_waiting_for_children) in KINDS {
    let stashed = LEVELS.map(|level| level.should_stash(kind));
    assert_eq!(stashed, [false, when_failed, when_waiting_for_children], "{kind:?}");
  }
}

/// A kind can be stashed exactly when some level stashes it.
#[test]
fn a_kind_can_be_stashed_when_some_level_stashes_it() {
  for (kind, ..) in KINDS {
    assert_eq!(Level::can_stash(kind), LEVELS.iter().any(|level| level.should_stash(kind)), "{kind:?}");
  }
}

/// `newState < currentState` (`ActorCell.scala:548`), with the order of the
/// constants (`ActorCell.scala:405-407`).
#[test]
fn a_level_is_below_the_levels_that_come_after_it() {
  for (left, level) in LEVELS.into_iter().enumerate() {
    for (right, before) in LEVELS.into_iter().enumerate() {
      assert_eq!(level.is_below(before), left < right, "{level:?} {before:?}");
    }
  }
}
