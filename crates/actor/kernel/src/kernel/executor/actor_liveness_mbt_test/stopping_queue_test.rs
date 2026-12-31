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

//! The queue of the actor that the replay in the module above stops: a run stands
//! still before it takes a message, and with the message in its hand.

use alloc::vec::Vec;
use core::result;

use fraktor_actor_port::sync::LockFactory;

use super::{stop_at, BETWEEN, TAKEN};
use crate::kernel::{
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem},
  dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  message::Envelope,
  sync::Arc,
};

struct StoppingQueue(UnboundedQueue);

impl MessageQueue for StoppingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.0.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    stop_at(BETWEEN);
    self.0.dequeue().inspect(|_| stop_at(TAKEN))
  }

  fn has_messages(&self) -> bool {
    self.0.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.0.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.0.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.0.closes_on_drain()
  }
}

/// Makes the queue of the actor that the replay stops.
pub(super) struct StoppingQueues;

impl MessageQueueFactory for StoppingQueues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(StoppingQueue(UnboundedQueue::new(locks)))
  }
}
