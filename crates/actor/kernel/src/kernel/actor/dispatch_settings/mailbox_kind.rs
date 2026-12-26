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

//! The concrete queue kind a mailbox or dispatcher section selects.

use core::fmt;

use super::{MailboxRequirement, MailboxSemantics};
use crate::kernel::dispatch::message_queue::MessageQueueFactory;
use crate::kernel::sync::Arc;

/// The queue implementation and produced semantics of a mailbox section.
///
/// Mirrors the built-in `mailbox-type` classes in Pekko's `reference.conf`
/// plus a custom [`MessageQueueFactory`] paired with its
/// [`MailboxSemantics`].
#[derive(Clone, Default)]
pub enum MailboxKind {
  /// `org.apache.pekko.dispatch.UnboundedMailbox`.
  #[default]
  Unbounded,
  /// A private FIFO with one consumer and no capacity limit.
  SingleConsumerOnlyUnboundedMailbox,
  /// A bounded FIFO that rejects overflow without waiting for room.
  NonBlockingBoundedMailbox,
  /// `org.apache.pekko.dispatch.BoundedMailbox`.
  Bounded,
  /// `org.apache.pekko.dispatch.UnboundedDequeBasedMailbox`.
  UnboundedDeque,
  /// `org.apache.pekko.dispatch.BoundedDequeBasedMailbox`.
  BoundedDeque,
  /// `org.apache.pekko.dispatch.UnboundedControlAwareMailbox`.
  UnboundedControlAware,
  /// `org.apache.pekko.dispatch.BoundedControlAwareMailbox`.
  BoundedControlAware,
  /// `org.apache.pekko.event.LoggerMailboxType`.
  Logger,
  /// A caller-supplied queue factory and the semantics it produces.
  Custom(Arc<dyn MessageQueueFactory>, MailboxSemantics),
}

impl MailboxKind {
  pub(crate) fn is_bounded_builtin(&self) -> bool {
    !matches!(self, Self::Custom(_, _))
      && self.semantics().satisfies(&MailboxRequirement::Semantics(MailboxSemantics::Bounded))
  }

  /// Returns whether the queue of this kind takes an envelope without running
  /// anything of the user's and without waiting. The control-aware queues ask
  /// an envelope for its markers, and a custom queue is the user's.
  pub(crate) fn queues_plainly(&self) -> bool {
    matches!(self, Self::Unbounded | Self::UnboundedDeque | Self::SingleConsumerOnlyUnboundedMailbox)
  }

  /// Returns the [`MailboxSemantics`] produced by this mailbox kind.
  pub fn semantics(&self) -> MailboxSemantics {
    match self {
      | Self::Unbounded => MailboxSemantics::Unbounded,
      | Self::SingleConsumerOnlyUnboundedMailbox => MailboxSemantics::SingleConsumerUnbounded,
      // BoundedNodeMessageQueue also implements MultipleConsumerSemantics (Mailbox.scala:435-439).
      | Self::NonBlockingBoundedMailbox | Self::Bounded => MailboxSemantics::Bounded,
      | Self::UnboundedDeque => MailboxSemantics::UnboundedDeque,
      | Self::BoundedDeque => MailboxSemantics::BoundedDeque,
      | Self::UnboundedControlAware => MailboxSemantics::UnboundedControlAware,
      | Self::BoundedControlAware => MailboxSemantics::BoundedControlAware,
      | Self::Logger => MailboxSemantics::Logger,
      | Self::Custom(_, semantics) => semantics.clone(),
    }
  }
}

impl fmt::Debug for MailboxKind {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Unbounded => f.write_str("MailboxKind::Unbounded"),
      | Self::SingleConsumerOnlyUnboundedMailbox => f.write_str("MailboxKind::SingleConsumerOnlyUnboundedMailbox"),
      | Self::NonBlockingBoundedMailbox => f.write_str("MailboxKind::NonBlockingBoundedMailbox"),
      | Self::Bounded => f.write_str("MailboxKind::Bounded"),
      | Self::UnboundedDeque => f.write_str("MailboxKind::UnboundedDeque"),
      | Self::BoundedDeque => f.write_str("MailboxKind::BoundedDeque"),
      | Self::UnboundedControlAware => f.write_str("MailboxKind::UnboundedControlAware"),
      | Self::BoundedControlAware => f.write_str("MailboxKind::BoundedControlAware"),
      | Self::Logger => f.write_str("MailboxKind::Logger"),
      | Self::Custom(_, semantics) => f.debug_tuple("MailboxKind::Custom").field(semantics).finish(),
    }
  }
}
