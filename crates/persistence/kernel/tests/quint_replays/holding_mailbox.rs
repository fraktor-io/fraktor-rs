// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A mailbox that keeps back what is sent to an actor, so that a replay has a message in flight.

use std::{
  mem,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, OnceLock,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem},
  dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  message::Envelope,
};
use fraktor_actor_port::sync::LockFactory;

/// The mailbox of the persistent actor. It keeps back what is sent between [`hold`](Self::hold) and
/// [`stop_holding`](Self::stop_holding) until [`release`](Self::release).
pub(crate) struct HoldingQueue {
  arrived: UnboundedQueue,
  holding: AtomicBool,
  held: Mutex<Vec<ClassifiedEnvelope>>,
}

impl HoldingQueue {
  pub(crate) fn hold(&self) {
    self.held.lock().expect("held envelopes").clear();
    self.holding.store(true, Ordering::SeqCst);
  }

  /// Returns how many envelopes are held.
  pub(crate) fn stop_holding(&self) -> usize {
    self.holding.store(false, Ordering::SeqCst);
    self.held.lock().expect("held envelopes").len()
  }

  /// Queues the held envelopes and returns their number. It does not wake the actor.
  pub(crate) fn release(&self) -> usize {
    let held = mem::take(&mut *self.held.lock().expect("held envelopes"));
    let count = held.len();
    for envelope in held {
      assert!(self.arrived.enqueue_classified(envelope).is_ok(), "the mailbox is open");
    }
    count
  }
}

impl MessageQueue for HoldingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if self.holding.load(Ordering::SeqCst) {
      self.held.lock().expect("held envelopes").push(envelope);
      return Ok(());
    }
    self.arrived.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.arrived.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.arrived.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.arrived.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.arrived.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.arrived.closes_on_drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.arrived.enqueue_first(envelopes)
  }
}

/// Makes the one [`HoldingQueue`] of a world.
#[derive(Default)]
pub(crate) struct HoldingMailbox(OnceLock<Arc<HoldingQueue>>);

impl HoldingMailbox {
  pub(crate) fn queue(&self) -> &HoldingQueue {
    self.0.get().expect("the persistent actor has its mailbox")
  }
}

impl MessageQueueFactory for HoldingMailbox {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let queue = self.0.get_or_init(|| {
      Arc::new(HoldingQueue {
        arrived: UnboundedQueue::new(locks),
        holding: AtomicBool::new(false),
        held: Mutex::new(Vec::new()),
      })
    });
    Arc::clone(queue) as Arc<dyn MessageQueue>
  }
}
