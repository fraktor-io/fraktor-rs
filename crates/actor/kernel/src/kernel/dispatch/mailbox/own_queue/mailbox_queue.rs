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

//! What a mailbox reads its normal messages from.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::time::Duration;

use crate::kernel::{
  dispatch::message_queue::{ClassifiedEnvelope, MessagePriority, MessageQueue},
  message::Envelope,
  sync::Arc,
};

use super::{OwnConsumer, OwnQueue};

/// The queue of normal messages behind a mailbox.
pub(crate) enum MailboxQueue {
  /// The default queue of a mailbox that has it to itself. Its one consumer sits beside
  /// the actor ([`Seat`](super::Seat)).
  Own(OwnQueue),
  /// A queue that several consumers may read (Pekko's
  /// `MultipleConsumerSemantics`, `Mailbox.scala:533`), or that the user wrote.
  Shared {
    queue: Arc<dyn MessageQueue>,
    /// Whether the queue is the mailbox's own and takes an envelope without
    /// running anything of the user's
    /// ([`push_plainly`](super::super::Mailbox::push_plainly)).
    is_plain: bool,
  },
}

impl MailboxQueue {
  /// A queue that may run something of the user's when it takes an envelope.
  pub(crate) fn shared(queue: Arc<dyn MessageQueue>) -> Self {
    Self::Shared { queue, is_plain: false }
  }

  /// Returns the consumer of the mailbox's own queue, the first time.
  pub(crate) fn take_consumer(&self) -> Option<OwnConsumer> {
    match self {
      | Self::Own(own) => own.take_consumer(),
      | Self::Shared { .. } => None,
    }
  }

  /// Returns whether the queue takes an envelope of a sender without running
  /// anything of the user's.
  pub(crate) fn is_plain(&self) -> bool {
    match self {
      | Self::Own(_) => true,
      | Self::Shared { is_plain, .. } => *is_plain,
    }
  }

  pub(crate) fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    match self {
      | Self::Own(_) => ClassifiedEnvelope::new(envelope, MessagePriority::new(0)),
      | Self::Shared { queue, .. } => queue.classify(envelope),
    }
  }

  pub(crate) fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    match self {
      | Self::Own(own) => own.enqueue(envelope.into_envelope()),
      | Self::Shared { queue, .. } => queue.enqueue_classified(envelope),
    }
  }

  pub(crate) fn enqueue(&self, envelope: Envelope) -> Result<(), Envelope> {
    match self {
      | Self::Own(own) => own.enqueue(envelope),
      | Self::Shared { queue, .. } => queue.enqueue(envelope),
    }
  }

  pub(crate) fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    match self {
      | Self::Own(own) => own.enqueue_first(envelopes),
      | Self::Shared { queue, .. } => queue.enqueue_first(envelopes),
    }
  }

  /// Takes the first envelope, for whoever has the actor and with it `consumer`.
  pub(crate) fn dequeue(&self, consumer: Option<&mut Box<OwnConsumer>>) -> Option<Envelope> {
    match self {
      | Self::Own(_) => consumer?.dequeue(),
      | Self::Shared { queue, .. } => queue.dequeue(),
    }
  }

  pub(crate) fn has_messages(&self) -> bool {
    match self {
      | Self::Own(own) => own.has_messages(),
      | Self::Shared { queue, .. } => queue.has_messages(),
    }
  }

  pub(crate) fn has_own_messages(&self) -> bool {
    match self {
      | Self::Own(own) => own.has_messages(),
      | Self::Shared { queue, .. } => queue.has_own_messages(),
    }
  }

  pub(crate) fn number_of_messages(&self) -> usize {
    match self {
      | Self::Own(own) => own.number_of_messages(),
      | Self::Shared { queue, .. } => queue.number_of_messages(),
    }
  }

  pub(crate) fn closes_on_drain(&self) -> bool {
    match self {
      | Self::Own(_) => true,
      | Self::Shared { queue, .. } => queue.closes_on_drain(),
    }
  }

  pub(crate) fn wait_for_room(&self, spent: &mut Duration) -> bool {
    match self {
      | Self::Own(_) => false,
      | Self::Shared { queue, .. } => queue.wait_for_room(spent),
    }
  }

  pub(crate) fn wake_waiting_senders(&self) {
    match self {
      | Self::Own(_) => {},
      | Self::Shared { queue, .. } => queue.wake_waiting_senders(),
    }
  }

  pub(crate) fn gather_other_threads(&self) {
    match self {
      | Self::Own(_) => {},
      | Self::Shared { queue, .. } => queue.gather_other_threads(),
    }
  }

  pub(crate) fn calling_context_key(&self) -> usize {
    match self {
      | Self::Own(_) => 0,
      | Self::Shared { queue, .. } => queue.calling_context_key(),
    }
  }

  pub(crate) fn is_calling_context_admitted(&self, context: usize) -> bool {
    match self {
      | Self::Own(_) => false,
      | Self::Shared { queue, .. } => queue.is_calling_context_admitted(context),
    }
  }

  pub(crate) fn enter_calling_admission(&self, context: usize) {
    match self {
      | Self::Own(_) => {},
      | Self::Shared { queue, .. } => queue.enter_calling_admission(context),
    }
  }

  pub(crate) fn leave_calling_admission(&self, context: usize) {
    match self {
      | Self::Own(_) => {},
      | Self::Shared { queue, .. } => queue.leave_calling_admission(context),
    }
  }
}
