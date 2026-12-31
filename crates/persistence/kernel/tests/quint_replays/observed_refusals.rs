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

//! Mailboxes that report when they refuse a message that a replay needs for its next step.

use std::sync::{mpsc::Sender, Arc};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::{
  actor::dispatch_settings::{MailboxKind, MailboxSemantics},
  dispatch::message_queue::{
    BoundedQueue, ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue,
  },
  message::{Envelope, Message},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_persistence_kernel::journal::protocol::{
  ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse,
};

const OTHER: MessagePriority = MessagePriority::new(0);
const STEP: MessagePriority = MessagePriority::new(1);

/// Whether a replay goes no further when nobody takes `message`.
fn rank(message: &Message) -> MessagePriority {
  let batch = message.downcast_ref::<ReplayBatchResponse>().map(|batch| &batch.response);
  let response = batch.or_else(|| message.downcast_ref::<ReplayResponse>());
  let is_step = response.is_some_and(|response| !matches!(response, ReplayResponse::ReplayedMessage(_)))
    || message.is::<ReplayControl>()
    || message.is::<ReplayMessages>()
    || message.payload_type_name().ends_with("::Progress");
  if is_step {
    STEP
  } else {
    OTHER
  }
}

/// Makes queues with room for `places` messages.
struct ObservedRefusals {
  places: usize,
  refusals: Sender<()>,
}

impl MessageQueueFactory for ObservedRefusals {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(ObservedQueue {
      ranks: PriorityQueue::new(rank, true, locks),
      inner: BoundedQueue::new(self.places, locks),
      refusals: self.refusals.clone(),
    })
  }
}

struct ObservedQueue {
  /// Ranks the messages and holds none. `inner` ignores the rank and keeps the order of arrival.
  ranks: PriorityQueue,
  inner: BoundedQueue,
  refusals: Sender<()>,
}

impl MessageQueue for ObservedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.ranks.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let is_step = envelope.priority() == STEP;
    let offered = self.inner.enqueue_classified(envelope);
    if is_step && offered.is_err() {
      // The test may have ended already.
      match self.refusals.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
    offered
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.inner.closes_on_drain()
  }
}

/// A mailbox with `places` places that tells `refusals` about each step of a replay it has no room for.
///
/// It tells that in the offer, so before the refused message becomes a dead letter. The dead letter
/// can give the last admission back, and then the system may stop every actor that listens for it.
pub(crate) fn small_mailbox(places: usize, refusals: &Sender<()>) -> MailboxKind {
  let queues = ObservedRefusals { places, refusals: refusals.clone() };
  MailboxKind::Custom(Arc::new(queues), MailboxSemantics::Bounded)
}
