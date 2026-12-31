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

//! Mailboxes that report when a plugin tells the termination hook that its last call has returned.

use std::sync::{mpsc::Sender, Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::{
  actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
  dispatch::message_queue::{ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue},
  message::{Envelope, Message},
};
use fraktor_actor_port::sync::LockFactory;

const OTHER: MessagePriority = MessagePriority::new(0);
const COMPLETION: MessagePriority = MessagePriority::new(1);

fn rank(message: &Message) -> MessagePriority {
  if message.payload_type_name().ends_with("::DrainAcceptedCallsDone") {
    COMPLETION
  } else {
    OTHER
  }
}

/// Makes queues with room for `places` messages, or for any number.
struct ObservedCompletions {
  places: Option<usize>,
  attempts: Sender<bool>,
}

impl MessageQueueFactory for ObservedCompletions {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(ObservedQueue {
      inner: PriorityQueue::new(rank, true, locks),
      places: self.places,
      offer: Mutex::new(self.attempts.clone()),
    })
  }
}

struct ObservedQueue {
  inner: PriorityQueue,
  places: Option<usize>,
  /// One sender at a time looks for room, and reports whether its completion got a place.
  offer: Mutex<Sender<bool>>,
}

impl MessageQueue for ObservedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.inner.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let is_completion = envelope.priority() == COMPLETION;
    let attempts = self.offer.lock().expect("offer");
    let offered = if self.places.is_some_and(|places| self.inner.number_of_messages() >= places) {
      Err(envelope.into_envelope())
    } else {
      self.inner.enqueue_classified(envelope)
    };
    if is_completion {
      // The test may have ended already.
      match attempts.send(offered.is_ok()) {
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

/// Gives the default mailbox one place and leaves the unbounded one without a limit. Both tell
/// `attempts` about every completion, and whether the mailbox took it.
pub(crate) fn one_place_by_default(attempts: &Sender<bool>) -> DispatchSettings {
  let kind = |places, semantics| {
    MailboxKind::Custom(Arc::new(ObservedCompletions { places, attempts: attempts.clone() }), semantics)
  };
  let mut mailboxes = DispatchSettings::new();
  mailboxes.set_mailbox_kind("pekko.actor.default-mailbox", kind(Some(1), MailboxSemantics::Bounded));
  mailboxes.set_mailbox_kind("pekko.actor.mailbox.unbounded-queue-based", kind(None, MailboxSemantics::Unbounded));
  mailboxes
}
