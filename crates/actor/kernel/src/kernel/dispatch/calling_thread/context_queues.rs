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

//! The queues of the sending contexts of one calling-thread mailbox
//! (`CallingThreadDispatcher.scala:76-110`, `:356-362`, #2613, #2882).

use alloc::{collections::BTreeMap, vec::Vec};

use fraktor_actor_kernel_domain::executor::CallingThreadQueueVisits;
use fraktor_actor_port::sync::LockFactory;

use super::QueueVisit;
use crate::kernel::dispatch::message_queue::MessageQueue;
use crate::kernel::sync::{Arc, LockCell};

/// The queue of one context, and who may be about to put an envelope there.
struct ContextQueue {
  queue: Arc<dyn MessageQueue>,
  /// No two visits of a mailbox share a number, so the latest one also tells
  /// this entry from a later one of the same context.
  visits: CallingThreadQueueVisits,
}

struct Registered {
  by_context: BTreeMap<usize, ContextQueue>,
  latest_visit: u64,
  /// How many queues came after the latest sweep listed the registered ones.
  new_queues: usize,
}

impl Registered {
  fn visit(&mut self, context: usize) -> Option<Arc<dyn MessageQueue>> {
    let entry = self.by_context.get_mut(&context)?;
    self.latest_visit = CallingThreadQueueVisits::number_after(self.latest_visit);
    entry.visits = entry.visits.enter(self.latest_visit);
    Some(Arc::clone(&entry.queue))
  }

  /// Counts a new queue, and answers whether its registration starts a sweep. The
  /// count starts anew at the answer, so that one sweep starts and not one for each
  /// registration until it runs.
  fn count_new_queue(&mut self) -> bool {
    self.new_queues = self.new_queues.saturating_add(1);
    let starts_sweep = CallingThreadQueueVisits::starts_sweep(self.by_context.len(), self.new_queues);
    if starts_sweep {
      self.new_queues = 0;
    }
    starts_sweep
  }
}

/// Keeps the queue of each sending context, and forgets those of departed ones.
///
/// Pekko keeps a thread's queue in a `ThreadLocal` and weak references to the
/// queues of all threads, whose `gc()` forgets those of departed threads. Here
/// the execution host tells which contexts have departed. A live context keeps
/// its queue, however long it is empty.
///
/// Two things go beyond Pekko, whose garbage collector may take a departed
/// thread's queue with the messages in it. A queue stays until it is drained, and
/// while a [`QueueVisit`] holds it: code that runs at the very end of a thread may
/// still send after the host counts the thread as departed.
pub(crate) struct ContextQueues {
  registered: LockCell<Registered>,
}

impl ContextQueues {
  /// Registers `initial` as the queue of `context`.
  pub(crate) fn new(context: usize, initial: Arc<dyn MessageQueue>, locks: &dyn LockFactory) -> Self {
    let entry = ContextQueue { queue: initial, visits: CallingThreadQueueVisits::NONE };
    let registered = Registered { by_context: BTreeMap::from([(context, entry)]), latest_visit: 0, new_queues: 0 };
    Self { registered: LockCell::new(locks.new_lock(), "ContextQueues::registered", registered) }
  }

  /// Visits the queue of `context`, if it has one.
  pub(crate) fn visit(&self, context: usize) -> Option<QueueVisit<'_>> {
    let queue = self.registered.with(|registered| registered.visit(context))?;
    Some(QueueVisit::new(self, context, queue))
  }

  /// Registers `created` for `context` and visits it. Answers whether that starts a
  /// sweep. When the context got a queue meanwhile, the visit is to that one, no
  /// sweep starts, and `created` drops outside the lock.
  pub(crate) fn register(&self, context: usize, created: Arc<dyn MessageQueue>) -> (QueueVisit<'_>, bool) {
    let mut created = Some(created);
    let (queue, starts_sweep) = self.registered.with(|registered| {
      if let Some(existing) = registered.visit(context) {
        return (existing, false);
      }
      let queue = created.take().expect("`created` is taken once");
      let entry = ContextQueue { queue: Arc::clone(&queue), visits: CallingThreadQueueVisits::NONE };
      registered.by_context.insert(context, entry);
      let starts_sweep = registered.count_new_queue();
      (registered.visit(context).unwrap_or(queue), starts_sweep)
    });
    let visit = QueueVisit::new(self, context, queue);
    drop(created);
    (visit, starts_sweep)
  }

  /// Ends one visit to the queue of `context`, which stayed registered for it.
  pub(crate) fn leave(&self, context: usize) {
    self.registered.with(|registered| {
      if let Some(entry) = registered.by_context.get_mut(&context) {
        entry.visits = entry.visits.leave();
      }
    });
  }

  /// Returns the queue of `context` for a caller that only takes from it.
  pub(crate) fn get(&self, context: usize) -> Option<Arc<dyn MessageQueue>> {
    self.registered.with(|registered| registered.by_context.get(&context).map(|entry| Arc::clone(&entry.queue)))
  }

  /// Returns every context with its queue, for a caller that adds nothing.
  pub(crate) fn all(&self) -> Vec<(usize, Arc<dyn MessageQueue>)> {
    self
      .registered
      .with(|registered| registered.by_context.iter().map(|(&key, entry)| (key, Arc::clone(&entry.queue))).collect())
  }

  /// Forgets the queues of departed contexts that `is_drained` finds drained.
  ///
  /// `is_live` asks the host and `is_drained` the user's queue, so both run
  /// outside the lock, and a sender may come meanwhile. Its visit keeps the queue,
  /// also when it has ended again. The forgotten queues drop outside the lock as
  /// well.
  pub(crate) fn forget_departed(
    &self,
    is_live: impl Fn(usize) -> Option<bool>,
    is_drained: impl Fn(usize, &dyn MessageQueue) -> bool,
  ) {
    let registered: Vec<(usize, CallingThreadQueueVisits, Arc<dyn MessageQueue>)> =
      self.registered.with(|registered| {
        registered.new_queues = 0;
        registered.by_context.iter().map(|(&key, entry)| (key, entry.visits, Arc::clone(&entry.queue))).collect()
      });
    let mut swept = Vec::new();
    for (context, noted, queue) in registered {
      let is_live = is_live(context);
      if noted.may_sweep(is_live) {
        swept.push((context, noted, is_live, is_drained(context, &*queue)));
      }
    }
    if swept.is_empty() {
      return;
    }
    let forgotten: Vec<ContextQueue> = self.registered.with(|registered| {
      let by_context = &mut registered.by_context;
      let mut forgotten = Vec::new();
      for (context, noted, is_live, is_drained) in swept {
        if by_context.get(&context).is_some_and(|entry| entry.visits.may_forget(noted, is_live, is_drained)) {
          forgotten.extend(by_context.remove(&context));
        }
      }
      forgotten
    });
    drop(forgotten);
  }
}
