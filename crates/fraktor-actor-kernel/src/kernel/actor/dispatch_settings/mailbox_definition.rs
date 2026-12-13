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

//! The capacities one dispatcher or mailbox definition sets.

use super::{CapacityLimit, PushTimeout};

/// The capacities and push time-out one dispatcher or mailbox definition sets.
///
/// Mirrors the parts of a Pekko dispatcher or mailbox configuration
/// section that the bounded mailbox and stash read: the mailbox capacity
/// (`mailbox-capacity`), the `stash-capacity`, and the
/// `mailbox-push-timeout-time`. A `None` field is "not set in this section",
/// which the resolution keeps apart from an explicit
/// [`CapacityLimit::Unlimited`] or [`PushTimeout::Immediate`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct MailboxDefinition {
  /// The capacity of the mailbox itself, when this section sets one.
  pub mailbox_capacity: Option<CapacityLimit>,
  /// The capacity of the stash of an actor using this section, when set.
  pub stash_capacity: Option<CapacityLimit>,
  /// The push time-out of a bounded mailbox, when this section sets one.
  /// `None` inherits `default-mailbox` (`10s` by default, `reference.conf:694`).
  pub push_timeout: Option<PushTimeout>,
}

impl MailboxDefinition {
  /// Creates a definition from its two optional capacities, leaving
  /// `push_timeout` unset so it inherits `default-mailbox`.
  pub fn new(mailbox_capacity: Option<CapacityLimit>, stash_capacity: Option<CapacityLimit>) -> Self {
    Self { mailbox_capacity, stash_capacity, push_timeout: None }
  }

  /// Creates a definition with both capacities given as counts, where
  /// zero means unlimited, as a Pekko configuration value would read.
  /// `push_timeout` is left unset so it inherits `default-mailbox` (`10s`).
  pub fn bounded(mailbox_capacity: usize, stash_capacity: usize) -> Self {
    Self {
      mailbox_capacity: Some(CapacityLimit::from_count(mailbox_capacity)),
      stash_capacity: Some(CapacityLimit::from_count(stash_capacity)),
      push_timeout: None,
    }
  }

  /// Sets the push time-out policy of this definition.
  #[must_use]
  pub const fn with_push_timeout(mut self, push_timeout: PushTimeout) -> Self {
    self.push_timeout = Some(push_timeout);
    self
  }
}
