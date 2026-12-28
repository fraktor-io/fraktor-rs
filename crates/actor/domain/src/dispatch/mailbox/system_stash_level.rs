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

//! Pure decision of which system messages an actor sets aside.

use super::ClosedSystemMessageKind;

/// How much of its system messages an actor sets aside at present.
///
/// The three states of Pekko's `ActorCell.systemInvoke`
/// (`ActorCell.scala:405-407`). `crates/actor/kernel/specs/impl/actor_termination_impl.qnt`
/// models them as `stateOf` ([`Self::new`]) and `shouldStash`
/// ([`Self::should_stash`]).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum SystemStashLevel {
  /// The actor sets nothing aside (`DefaultState`).
  Default,
  /// The mailbox is suspended (`SuspendedState`).
  Suspended,
  /// The actor waits for its children to end before it goes on with its
  /// creation or its restart (`SuspendedWaitForChildrenState`).
  WaitingForChildren,
}

impl SystemStashLevel {
  /// Returns the level of an actor (`calculateState`, `ActorCell.scala:501-504`).
  ///
  /// `waits_for_children` is whether the actor waits for its children in its
  /// creation or its restart. The wait in its termination does not count
  /// (`dungeon/Children.scala:203-206`).
  #[must_use]
  pub const fn new(waits_for_children: bool, mailbox_suspended: bool) -> Self {
    if waits_for_children {
      Self::WaitingForChildren
    } else if mailbox_suspended {
      Self::Suspended
    } else {
      Self::Default
    }
  }

  /// Returns whether there is a level that sets a message of `kind` aside.
  ///
  /// A caller that gets `false` needs no level to handle the message.
  #[must_use]
  pub const fn can_stash(kind: ClosedSystemMessageKind) -> bool {
    Self::WaitingForChildren.should_stash(kind)
  }

  /// Returns whether an actor at this level sets a message of `kind` aside
  /// (`shouldStash`, `ActorCell.scala:515-520`).
  ///
  /// `Failed` is both `StashWhenFailed` and `StashWhenWaitingForChildren`.
  /// `Suspend`, `Resume`, and `Recreate` are the latter only, and the other
  /// kinds are neither (`sysmsg/SystemMessage.scala:222-287`).
  #[must_use]
  pub const fn should_stash(self, kind: ClosedSystemMessageKind) -> bool {
    match self {
      | Self::Default => false,
      | Self::Suspended => matches!(kind, ClosedSystemMessageKind::Failed),
      | Self::WaitingForChildren => matches!(
        kind,
        ClosedSystemMessageKind::Failed
          | ClosedSystemMessageKind::Suspend
          | ClosedSystemMessageKind::Resume
          | ClosedSystemMessageKind::Recreate
      ),
    }
  }

  /// Returns whether this level is below `before`, so that an actor which
  /// was at `before` takes up what it has set aside
  /// (`newState < currentState`, `ActorCell.scala:548`).
  #[must_use]
  pub const fn is_below(self, before: Self) -> bool {
    match self {
      | Self::Default => !matches!(before, Self::Default),
      | Self::Suspended => matches!(before, Self::WaitingForChildren),
      | Self::WaitingForChildren => false,
    }
  }
}
