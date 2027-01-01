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

//! Per-thread message queue for `CallingThreadDispatcher`
//! (`CallingThreadDispatcher.scala:117-133`, `:209-221`, `:349-376`, #2613).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, VecDeque},
  vec::Vec,
};
use core::{mem, time::Duration};

use fraktor_actor_port::sync::LockFactory;

use super::{ContextQueues, QueueVisit};
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue};
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, LockCell};

#[cfg(test)]
#[path = "per_thread_queue_test.rs"]
mod tests;

/// Factory that creates one underlying queue per sending context.
type QueueFactory = Box<dyn Fn() -> Arc<dyn MessageQueue> + Send + Sync>;

/// Resolves the calling context key (OS thread ID on `std`, or execution
/// context key in `no_std`).
pub(crate) type ContextKeyFn = Arc<dyn Fn() -> usize + Send + Sync>;

/// Tells whether the context of a key is live, `None` when nobody knows
/// (`ExecutionHost::is_context_live`).
type ContextLivenessFn = Box<dyn Fn(usize) -> Option<bool> + Send + Sync>;

/// A [`MessageQueue`] that keeps one underlying queue per sending thread,
/// mirroring Pekko's `CallingThreadMailbox.q`
/// (`CallingThreadDispatcher.scala:355-376`, #2613).
///
/// Each sending thread enqueues into and dequeues from its own queue, so a
/// thread running the actor never steals messages enqueued concurrently by
/// another thread. On `resume`, [`gather_other_threads`](Self::gather_other_threads)
/// moves all messages from every other thread's queue into the resuming
/// thread's queue (`CallingThreadDispatcher.scala:117-133`, `:209-221`).
///
/// The drained queues of departed contexts go when new contexts register, as
/// Pekko's `gc()` runs in `registerQueue` (`:83-106`), though only once half of the
/// queues are new, and after a gather or a drain has emptied them (#2882). A live context keeps its queue, as a live
/// thread keeps its `ThreadLocal` (`:356-362`).
pub(crate) struct CallingThreadQueue {
  factory: QueueFactory,
  context_key: ContextKeyFn,
  is_live: ContextLivenessFn,
  queues: ContextQueues,
  overflow: LockCell<BTreeMap<usize, DropOneByOne<VecDeque<ClassifiedEnvelope>>>>,
  admitted: LockCell<BTreeMap<usize, usize>>,
}

impl CallingThreadQueue {
  /// Creates a per-thread queue backed by `factory` and keyed by `context_key`,
  /// seeding the calling context with `initial`. `is_live` tells which contexts
  /// have departed.
  pub(crate) fn with_initial(
    initial: Arc<dyn MessageQueue>,
    factory: QueueFactory,
    context_key: ContextKeyFn,
    is_live: ContextLivenessFn,
    locks: &dyn LockFactory,
  ) -> Self {
    let queues = ContextQueues::new((context_key)(), initial, locks);
    Self {
      factory,
      context_key,
      is_live,
      queues,
      overflow: LockCell::new(locks.new_lock(), "CallingThreadQueue::overflow", BTreeMap::new()),
      admitted: LockCell::new(locks.new_lock(), "CallingThreadQueue::admitted", BTreeMap::new()),
    }
  }

  /// Visits the calling context's queue, creating it at the first send.
  fn own_queue(&self) -> QueueVisit<'_> {
    let key = (self.context_key)();
    if let Some(existing) = self.queues.visit(key) {
      return existing;
    }
    let (visit, starts_sweep) = self.queues.register(key, (self.factory)());
    if starts_sweep {
      self.reclaim_departed();
    }
    visit
  }

  fn existing_own_queue(&self) -> Option<Arc<dyn MessageQueue>> {
    self.queues.get((self.context_key)())
  }

  /// Forgets the drained queues of departed contexts that nobody visits. A queue
  /// stays while overflow of its context waits, because a gather finds overflow by
  /// the registered queues. Only a visitor of the queue adds to that overflow.
  fn reclaim_departed(&self) {
    self
      .queues
      .forget_departed(&self.is_live, |context, queue| !queue.has_messages() && !self.has_overflow_for(context));
  }

  fn pop_own_overflow(&self) -> Option<Envelope> {
    self.pop_overflow_for((self.context_key)()).map(ClassifiedEnvelope::into_envelope)
  }

  fn has_overflow_for(&self, key: usize) -> bool {
    self.overflow.with(|map| map.get(&key).is_some_and(|queue| !queue.is_empty()))
  }

  fn has_own_overflow(&self) -> bool {
    self.has_overflow_for((self.context_key)())
  }

  fn push_own_overflow(&self, own_key: usize, envelope: ClassifiedEnvelope) {
    self.overflow.with(|map| map.entry(own_key).or_default().push_back(envelope));
  }

  fn push_front_overflow(&self, key: usize, envelope: ClassifiedEnvelope) {
    self.overflow.with(|map| map.entry(key).or_default().push_front(envelope));
  }

  fn pop_overflow_for(&self, key: usize) -> Option<ClassifiedEnvelope> {
    self.overflow.with(|map| {
      let envelope = map.get_mut(&key).and_then(|queue| queue.pop_front());
      if map.get(&key).is_some_and(|queue| queue.is_empty()) {
        map.remove(&key);
      }
      envelope
    })
  }

  /// Moves gathered overflow entries for `key` into `own` in FIFO order until
  /// overflow is empty or `own` refuses an entry, keeping any later tail
  /// enqueue behind older overflow entries without re-running `classify` (#2890).
  fn spill_overflow_into(&self, key: usize, own: &dyn MessageQueue) {
    while let Some(classified) = self.pop_overflow_for(key) {
      let priority = classified.priority();
      if let Err(refused) = own.enqueue_classified(classified) {
        self.push_front_overflow(key, ClassifiedEnvelope::new(refused, priority));
        break;
      }
    }
  }

  /// Classifies a gathered envelope for `own` and appends it without bypassing
  /// any existing destination overflow (`CallingThreadDispatcher.scala:109-123`,
  /// #2894, #2890). A classification made by the source context's queue does
  /// not hold for `own`.
  fn enqueue_gathered(&self, own_key: usize, own: &dyn MessageQueue, envelope: Envelope) {
    let classified = own.classify(envelope);
    if self.has_overflow_for(own_key) {
      self.spill_overflow_into(own_key, own);
      if self.has_overflow_for(own_key) {
        self.push_own_overflow(own_key, classified);
        return;
      }
    }
    let priority = classified.priority();
    if let Err(refused) = own.enqueue_classified(classified) {
      self.push_own_overflow(own_key, ClassifiedEnvelope::new(refused, priority));
    }
  }
}

impl MessageQueue for CallingThreadQueue {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.own_queue().classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let key = (self.context_key)();
    let own = self.own_queue();
    if self.has_overflow_for(key) {
      self.spill_overflow_into(key, &*own);
      if self.has_overflow_for(key) {
        return Err(envelope.into_envelope());
      }
    }
    own.enqueue_classified(envelope)
  }

  fn wait_for_room(&self, spent: &mut Duration) -> bool {
    self.own_queue().wait_for_room(spent)
  }

  fn wake_waiting_senders(&self) {
    for (_, queue) in self.queues.all() {
      queue.wake_waiting_senders();
    }
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.existing_own_queue().and_then(|queue| queue.dequeue()).or_else(|| self.pop_own_overflow())
  }

  fn has_messages(&self) -> bool {
    self.queues.all().iter().any(|(_, queue)| queue.has_messages())
      || self.overflow.with(|map| map.values().any(|queue| !queue.is_empty()))
  }

  fn has_own_messages(&self) -> bool {
    self.existing_own_queue().is_some_and(|queue| queue.has_messages()) || self.has_own_overflow()
  }

  fn gather_other_threads(&self) {
    let own_key = (self.context_key)();
    let mut others = self.queues.all();
    others.retain(|(key, _)| *key != own_key);
    if others.is_empty() {
      return;
    }
    let own = self.own_queue();
    // A context's overflow follows its queue, before the next context's
    // envelopes. It is taken one at a time: `classify` is a user callback, and
    // an unwind out of it must leave the rest queued.
    for (other_key, other) in others {
      while let Some(envelope) = other.dequeue() {
        self.enqueue_gathered(own_key, &*own, envelope);
      }
      while let Some(classified) = self.pop_overflow_for(other_key) {
        self.enqueue_gathered(own_key, &*own, classified.into_envelope());
      }
    }
    self.reclaim_departed();
  }

  fn calling_context_key(&self) -> usize {
    (self.context_key)()
  }

  fn is_calling_context_admitted(&self, context: usize) -> bool {
    self.admitted.with(|map| map.contains_key(&context))
  }

  fn enter_calling_admission(&self, context: usize) {
    self.admitted.with(|map| {
      *map.entry(context).or_insert(0) += 1;
    });
  }

  fn leave_calling_admission(&self, context: usize) {
    self.admitted.with(|map| {
      if let Some(depth) = map.get_mut(&context) {
        *depth -= 1;
        if *depth == 0 {
          map.remove(&context);
        }
      }
    });
  }

  fn number_of_messages(&self) -> usize {
    let queued: usize = self.queues.all().iter().map(|(_, queue)| queue.number_of_messages()).sum();
    let overflow: usize = self.overflow.with(|map| map.values().map(|queue| queue.len()).sum());
    queued + overflow
  }

  fn drain(&self) -> Vec<Envelope> {
    let mut drained = DropOneByOne(Vec::new());
    for (_, queue) in self.queues.all() {
      drained.extend(queue.drain());
    }
    for queue in self.overflow.with(mem::take).into_values() {
      drained.extend(queue.into_iter().map(ClassifiedEnvelope::into_envelope));
    }
    self.reclaim_departed();
    drained.into_inner()
  }

  fn closes_on_drain(&self) -> bool {
    false
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.own_queue().enqueue_first(envelopes)
  }
}
