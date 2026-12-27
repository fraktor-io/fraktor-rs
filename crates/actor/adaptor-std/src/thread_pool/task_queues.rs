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

//! The queues of a [`ForkJoinExecutor`](super::ForkJoinExecutor), and how a
//! worker chooses among them. Nothing here needs the pool's lock.

use std::{
  iter,
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    OnceLock,
  },
};

use fraktor_actor_port::executor::TaskPeekingMode;

use super::{
  fork_join_decision::{next_streak, prefers_local, turn_of, PoolView},
  pool_gate::PoolGate,
  task_queue::{TaskQueue, NO_TASK},
  worker_loop::Task,
};

#[cfg(test)]
#[path = "task_queues_test.rs"]
mod tests;

/// What the worker of one slot owns: the tasks its callbacks submitted, how
/// many of them it claimed in a row, and the slot it last took a task from. It
/// has cache lines of its own, so that two busy workers do not slow each other
/// down.
#[repr(align(128))]
struct Lane {
  queue: TaskQueue,
  streak: AtomicUsize,
  served: AtomicUsize,
}

/// The lanes of the first slots, and of the slots after them once the pool
/// has made up for a blocked worker.
struct Lanes {
  first: Box<[Lane]>,
  more: OnceLock<Box<Self>>,
}

/// The tasks that no worker of the pool submitted.
///
/// `clock` orders them against those of the workers. It is even, and each task
/// from outside moves it on and takes the new time. A worker's task takes the
/// odd time after the last one, so a worker that submits only reads it. Tasks
/// that two workers submit between two tasks from outside are equally old.
#[repr(align(128))]
struct Outside {
  queue: TaskQueue,
  clock: AtomicU64,
}

pub(super) struct TaskQueues {
  peeking_mode: TaskPeekingMode,
  lanes: Lanes,
  outside: Outside,
}

/// A task that was queued, and what its submitter saw at that moment.
pub(super) struct Queued {
  pub(super) stamp: u64,
  /// The tasks in the same queue, this one included.
  pub(super) waiting: usize,
  pub(super) view: PoolView,
}

impl Lane {
  const fn new() -> Self {
    Self { queue: TaskQueue::new(), streak: AtomicUsize::new(0), served: AtomicUsize::new(usize::MAX) }
  }
}

impl Lanes {
  fn new(count: usize) -> Self {
    Self { first: (0..count).map(|_| Lane::new()).collect(), more: OnceLock::new() }
  }

  fn lane(&self, slot: usize) -> &Lane {
    let mut lanes = self;
    let mut place = slot;
    while place >= lanes.first.len() {
      place -= lanes.first.len();
      lanes = lanes.more.get_or_init(|| Box::new(Self::new((lanes.first.len() * 2).max(1))));
    }
    &lanes.first[place]
  }
}

impl TaskQueues {
  pub(super) fn new(parallelism: usize, peeking_mode: TaskPeekingMode) -> Self {
    let outside = Outside { queue: TaskQueue::new(), clock: AtomicU64::new(0) };
    Self { peeking_mode, lanes: Lanes::new(parallelism), outside }
  }

  /// The queue that `origin` submits to: the lane of a worker's slot, or the
  /// one for tasks from outside.
  pub(super) fn queue(&self, origin: Option<usize>) -> &TaskQueue {
    origin.map_or(&self.outside.queue, |slot| &self.lanes.lane(slot).queue)
  }

  /// Queues `task`, submitted by the worker of the slot `origin` or from
  /// outside, or hands it back when the pool is closed.
  ///
  /// The gate is read inside the lock of the queue. A worker that goes through
  /// the queues says so at the gate first, and takes the same lock. So it finds
  /// the task, or this call finds the worker's note.
  pub(super) fn push(&self, origin: Option<usize>, task: Task, gate: &PoolGate) -> Result<Queued, Task> {
    let mut queue = self.queue(origin).lock();
    let view = gate.view();
    if view.closed {
      return Err(task);
    }
    let stamp = match origin {
      | Some(_) => self.outside.clock.load(Ordering::Relaxed) | 1,
      | None => self.tick(),
    };
    queue.push(stamp, task);
    Ok(Queued { stamp, waiting: queue.len(), view })
  }

  fn tick(&self) -> u64 {
    self.outside.clock.fetch_add(2, Ordering::Relaxed) + 2
  }

  /// The tasks in the lanes of `slots` and in the outside queue. It takes one
  /// lock after the other, in this order.
  pub(super) fn waiting(&self, slots: impl Iterator<Item = usize>) -> usize {
    slots.map(Some).chain(iter::once(None)).map(|origin| self.queue(origin).lock().len()).sum()
  }

  /// Starts a new streak for a worker that found no task.
  pub(super) fn end_streak(&self, slot: usize) {
    self.lanes.lane(slot).streak.store(0, Ordering::Relaxed);
  }

  /// Takes the next task of the worker `slot`: from its own queue first
  /// (oldest under `FIFO`, newest under `LIFO`), or the oldest of all the
  /// others. Returns `None` when it finds no task or the pool has a worker too
  /// many. The caller then asks again under the pool's lock.
  pub(super) fn claim(&self, slot: usize, gate: &PoolGate) -> Option<Task> {
    let own = self.lanes.lane(slot);
    loop {
      let streak = own.streak.load(Ordering::Relaxed);
      let tasks = usize::from(own.queue.oldest() != NO_TASK);
      // Below the cap no amount of other work changes the answer, so nobody
      // looks for it.
      let foreign = if prefers_local(tasks, usize::MAX, streak) { None } else { self.oldest_foreign(slot) };
      let local = prefers_local(tasks, usize::from(foreign.is_some()), streak);
      let (latest, peer, queue) = if local { (NO_TASK, None, &own.queue) } else { foreign? };
      let mut queue = queue.lock();
      if gate.view().surplus {
        return None;
      }
      let newest = local && self.peeking_mode == TaskPeekingMode::Lifo;
      // Another worker may have taken the chosen task meanwhile. A younger one
      // stays here, because an older one may wait elsewhere, and the worker
      // chooses again. After this lock it reads the hint that belongs to it.
      let task = if newest { queue.pop_newest() } else { queue.pop_oldest(latest) };
      drop(queue);
      if task.is_some() {
        own.streak.store(next_streak(streak, local), Ordering::Relaxed);
        if let Some(peer) = peer {
          own.served.store(peer, Ordering::Relaxed);
        }
        return task;
      }
    }
  }

  /// The queue that starts with the oldest task outside the lane of `slot`, the
  /// stamp of that task, and the slot the queue belongs to. Workers whose tasks are equally old take
  /// turns, so that none of them waits for good.
  fn oldest_foreign(&self, slot: usize) -> Option<(u64, Option<usize>, &TaskQueue)> {
    let served = self.lanes.lane(slot).served.load(Ordering::Relaxed);
    let mut stamp = self.outside.queue.oldest();
    let mut peer = None;
    let mut queue = &self.outside.queue;
    let mut base = 0;
    let mut segment = Some(&self.lanes);
    while let Some(lanes) = segment {
      for (place, lane) in lanes.first.iter().enumerate() {
        let candidate = base + place;
        let hint = lane.queue.oldest();
        if hint == NO_TASK || candidate == slot {
          continue;
        }
        // Among equally old tasks the outside queue stays ahead of every lane.
        let is_next = hint < stamp
          || (hint == stamp && peer.is_some_and(|chosen| turn_of(candidate, served) < turn_of(chosen, served)));
        if is_next {
          (stamp, peer, queue) = (hint, Some(candidate), &lane.queue);
        }
      }
      base += lanes.first.len();
      segment = lanes.more.get().map(Box::as_ref);
    }
    (stamp != NO_TASK).then_some((stamp, peer, queue))
  }
}
