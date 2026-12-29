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

//! Mailboxes of streams that lose the wake-ups of other actors.
//!
//! A callback of a stage goes into the queue of its interpreter, and then a message wakes the actor
//! that runs the interpreter. Here the callback is queued as ever, but the message is lost if a
//! pool thread sends it. Pool threads send the actors of a walk no other messages. What the walk
//! itself sends arrives, so only what the hub and its users tell each other goes unheard.

use std::{
  sync::Arc,
  thread::{self, ThreadId},
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::{
  dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  message::Envelope,
};
use fraktor_actor_port::sync::LockFactory;

pub(crate) struct WakeLosingMailboxes {
  /// The thread of the walk.
  pub(crate) walk: ThreadId,
}

impl MessageQueueFactory for WakeLosingMailboxes {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(WakeLosingQueue { walk: self.walk, kept: UnboundedQueue::new(locks) })
  }
}

struct WakeLosingQueue {
  walk: ThreadId,
  kept: UnboundedQueue,
}

impl MessageQueue for WakeLosingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if thread::current().id() == self.walk {
      self.kept.enqueue_classified(envelope)
    } else {
      Ok(())
    }
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.kept.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.kept.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.kept.number_of_messages()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.kept.enqueue_first(envelopes)
  }

  fn drain(&self) -> Vec<Envelope> {
    self.kept.drain()
  }
}
