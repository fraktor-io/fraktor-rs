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

//! The queue of an attached actor before its guardian builds the real one.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::time::Duration;

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::dispatch::message_queue::ClassifiedEnvelope;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::PanicPayload;

use crate::kernel::execution_host::catch_unwind;
/// The queue of an actor that `attachChild` created, until its guardian
/// takes the `Supervise` and builds the queue the actor's mailbox type
/// names (Pekko's `UnstartedCell`, `RepointableActorRef.scala:192-305`).
///
/// Until then it keeps what is sent, in order, in a queue without bound,
/// as `UnstartedCell` does. [`build_and_move`](Self::build_and_move) calls
/// the factory in the guardian's turn, as `newCell` does inside `point`
/// (`RepointableActorRef.scala:112-121`), and moves the kept envelopes into
/// the built queue before it takes over (`UnstartedCell.replaceWith`).
use core::mem;
pub(crate) struct UnstartedQueue {
  buffer: UnboundedQueue,
  build: Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>,
  /// Whether others take from the real queue too (a balancing team).
  shares_real: bool,
  real: spin::Once<Arc<dyn MessageQueue>>,
  moving: AtomicBool,
  late: LockCell<Vec<ClassifiedEnvelope>>,
  failed: AtomicBool,
}

impl UnstartedQueue {
  /// A queue that waits to build its real queue with `build`, which may
  /// throw when it calls a queue factory of the user's.
  pub(crate) fn new(build: Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>) -> Self {
    Self::with_real(build, false)
  }

  /// A queue that waits to hand over to `team_queue`, the queue the actor
  /// shares with its balancing team. What it kept is all it ever drains.
  pub(crate) fn shared(team_queue: Arc<dyn MessageQueue>) -> Self {
    Self::with_real(Box::new(move || Arc::clone(&team_queue)), true)
  }

  fn with_real(build: Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>, shares_real: bool) -> Self {
    Self {
      buffer: UnboundedQueue::new(&SpinLockFactory),
      build,
      shares_real,
      real: spin::Once::new(),
      moving: AtomicBool::new(false),
      late: LockCell::new(SpinLockFactory.new_lock(), "UnstartedQueue::late", Vec::new()),
      failed: AtomicBool::new(false),
    }
  }

  /// Returns whether the real queue was built. An envelope classified
  /// before it was is classified again by the real queue.
  pub(crate) fn has_real(&self) -> bool {
    self.real.is_completed()
  }

  /// Returns whether the real queue has taken over and the move of what was
  /// kept has ended: a send then goes straight to the real queue and needs
  /// the mailbox's gate no more. The move is marked before the real queue is
  /// set, so a real queue seen here comes with a mark that only the end of
  /// the move clears.
  pub(crate) fn is_settled(&self) -> bool {
    self.has_real() && !self.moving.load(Ordering::Acquire)
  }

  /// Returns whether the factory threw when the guardian built the queue.
  pub(crate) fn has_failed(&self) -> bool {
    self.failed.load(Ordering::Acquire)
  }

  /// Builds the real queue with the factory. A factory that throws leaves a
  /// queue without bound and hands back what it threw, as `initWithFailure`
  /// gives the cell an `UnboundedMailbox` (`dungeon/Dispatch.scala:117-125`).
  fn build(&self) -> (Arc<dyn MessageQueue>, Option<PanicPayload>) {
    match catch_unwind(|| (self.build)()) {
      | Ok(queue) => (queue, None),
      | Err(payload) => {
        self.failed.store(true, Ordering::Release);
        (Arc::from(Box::new(UnboundedQueue::new(&SpinLockFactory)) as Box<dyn MessageQueue>), Some(payload))
      },
    }
  }

  /// Builds the real queue and moves what was kept into it, in order, before
  /// it takes over (`UnstartedCell.replaceWith`,
  /// `RepointableActorRef.scala:211-238`). Does nothing once the real queue
  /// has taken over.
  ///
  /// `in_gate` runs its work inside the mailbox's gate and tells it whether
  /// the mailbox has closed. There everything kept is taken at once and the
  /// move begins. Outside the gate each taken envelope is classified by the
  /// real queue (invariant I16; a panic there drops the envelope) and handed to
  /// `offer`, which puts it on the real queue, or hands it back when the queue
  /// has no room or the mailbox has closed. A send that comes while
  /// the move runs, from another thread or from inside it (a `classify`, a
  /// dead letter's subscriber), is classified by the real queue and kept
  /// behind; the move puts those on the real queue after what was kept,
  /// inside the gate where it ends, so it always ends and the order holds,
  /// as a send to Pekko's `UnstartedCell` waits for `replaceWith`'s lock.
  /// `refused` takes what the real queue had no room for once the move has
  /// ended, so it may send to the actor again.
  ///
  /// The mailbox may close meanwhile, on another thread. Its close drains
  /// outside the gate, and may be done before the real queue takes over. So
  /// the move of a closed mailbox never ends: every send goes on taking the
  /// gate, where the mailbox turns it away, and nothing reaches a real queue
  /// that nobody drains. What waits behind the move is left to the drain of
  /// the close, which has yet to come for it.
  /// The move to a queue shared with a balancing team ends all the same: the
  /// rest of the team takes from it, also what is sent to the closed member.
  ///
  /// `put` puts an envelope on the real queue where the move ends, inside the
  /// gate already.
  ///
  /// Returns what the factory threw, for the actor's `Create` to raise.
  pub(crate) fn build_and_move(
    &self,
    in_gate: impl Fn(&mut dyn FnMut(bool)),
    offer: impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Option<Envelope>,
    put: impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
    mut refused: impl FnMut(Envelope),
  ) -> Option<PanicPayload> {
    if self.has_real() {
      return None;
    }
    let (real, failure) = self.build();
    let mut kept = Vec::new();
    in_gate(&mut |_| {
      kept.extend(self.buffer.drain());
      self.moving.store(true, Ordering::Release);
      self.real.call_once(|| Arc::clone(&real));
    });
    let mut refusals = Vec::new();
    for envelope in kept {
      let Ok(classified) = catch_unwind(|| real.classify(envelope)) else {
        continue;
      };
      refusals.extend(offer(real.as_ref(), classified));
    }
    in_gate(&mut |closed| {
      if closed && !self.shares_real {
        return;
      }
      let late = self.late.with(mem::take);
      refusals.extend(late.into_iter().filter_map(|classified| put(real.as_ref(), classified).err()));
      self.moving.store(false, Ordering::Release);
    });
    refusals.into_iter().for_each(&mut refused);
    failure
  }

  fn current(&self) -> &dyn MessageQueue {
    match self.real.get() {
      | Some(real) => real.as_ref(),
      | None => &self.buffer,
    }
  }
}

impl MessageQueue for UnstartedQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.current().classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if self.moving.load(Ordering::Acquire) {
      self.late.with(|late| late.push(envelope));
      return Ok(());
    }
    self.current().enqueue_classified(envelope)
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    self.current().wait_for_room(spent)
  }

  fn wake_waiting_senders(&self) {
    self.current().wake_waiting_senders();
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.current().dequeue()
  }

  fn has_messages(&self) -> bool {
    self.current().has_messages() || !self.late.with(|late| late.is_empty())
  }

  fn number_of_messages(&self) -> usize {
    self.current().number_of_messages() + self.late.with(|late| late.len())
  }

  /// Leaves the queue of a balancing team to the rest of the team.
  fn drain(&self) -> Vec<Envelope> {
    let mut drained = if self.shares_real { self.buffer.drain() } else { self.current().drain() };
    let late = self.late.with(mem::take);
    drained.extend(late.into_iter().map(ClassifiedEnvelope::into_envelope));
    drained
  }

  fn closes_on_drain(&self) -> bool {
    self.current().closes_on_drain()
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.current().enqueue_first(envelopes)
  }
}
