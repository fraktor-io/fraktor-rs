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

//! The queues and the sleeping workers of a
//! [`ForkJoinExecutor`](super::ForkJoinExecutor), all behind its one lock.

use std::{collections::VecDeque, io};

use fraktor_actor_port::{executor::TaskPeekingMode, RejectedExecution};

use super::{
  fork_join_decision::{at_full_throttle, next_streak, prefers_local, spawns_worker, wakes_peer},
  worker_loop::Task,
};

#[cfg(test)]
#[path = "fork_join_state_test.rs"]
mod tests;

/// A task with its place in the order of all submissions.
type Ticket = (u64, Task);

/// What one worker owns: the tasks its callbacks submitted, how many of them
/// it claimed in a row, whether a thread is currently spawned for it, whether
/// that thread has entered the worker loop yet, and whether it is currently
/// inside a managed [`blocking`](super::blocking) section.
#[derive(Default)]
struct Slot {
  local: VecDeque<Ticket>,
  streak: usize,
  spawned: bool,
  arrived: bool,
  blocked: bool,
}

/// The state of a [`ForkJoinExecutor`](super::ForkJoinExecutor). Each method
/// is one step of `crates/actor/adaptor-std/specs/impl/std_fork_join_executor_impl.qnt`
/// and `crates/actor/adaptor-std/specs/interface/std_fork_join_blocking_contract.qnt`,
/// running under the executor's lock.
pub(super) struct ForkJoinState {
  parallelism: usize,
  max_pool_size: usize,
  minimum_runnable: usize,
  slots: Vec<Slot>,
  outside: VecDeque<Ticket>,
  peeking_mode: TaskPeekingMode,
  submitted: u64,
  /// The tasks that wait in all the queues.
  pending: usize,
  /// The tasks that wait in the slots' queues.
  pending_local: usize,
  asleep: usize,
  signalled: usize,
  /// Threads spawned that have not yet called `arrive`.
  starting: usize,
  /// Total currently spawned worker threads (base plus compensating).
  spawned: usize,
  /// Total spawned worker threads that have called `arrive`.
  arrived: usize,
  /// Workers currently inside a managed blocking section.
  blocked: usize,
  shutdown: bool,
}

impl ForkJoinState {
  pub(super) fn with_limits(
    parallelism: usize,
    max_pool_size: usize,
    minimum_runnable: usize,
    peeking_mode: TaskPeekingMode,
  ) -> Self {
    let max_pool_size = max_pool_size.max(parallelism);
    Self {
      parallelism,
      max_pool_size,
      minimum_runnable,
      slots: (0..parallelism).map(|_| Slot::default()).collect(),
      outside: VecDeque::new(),
      peeking_mode,
      submitted: 0,
      pending: 0,
      pending_local: 0,
      asleep: 0,
      signalled: 0,
      starting: 0,
      spawned: 0,
      arrived: 0,
      blocked: 0,
      shutdown: false,
    }
  }

  /// Target total worker limit given the current number of blocked workers,
  /// bounded by `max_pool_size`.
  ///
  /// Mirrors Pekko v2.0.0 `fork-join-executor.maximum-pool-size` and
  /// `minimum-runnable` (`reference.conf:492-514`): when `blocked == 0` or
  /// `minimum_runnable == 0`, the limit equals `parallelism`; otherwise the
  /// pool compensates up to `max(parallelism, blocked + min(minimum_runnable, parallelism))`
  /// capped at `max_pool_size`.
  pub(super) fn effective_limit(&self) -> usize {
    let min_runnable = self.minimum_runnable.min(self.parallelism);
    if self.blocked == 0 || min_runnable == 0 {
      self.parallelism
    } else {
      self.parallelism.max(self.blocked.saturating_add(min_runnable)).min(self.max_pool_size)
    }
  }

  /// Whether the pool currently has more spawned workers than its target
  /// `effective_limit`.
  pub(super) fn is_surplus(&self) -> bool {
    self.spawned > self.effective_limit()
  }

  fn spawnable_slots(&self) -> usize {
    self.effective_limit().saturating_sub(self.spawned)
  }

  pub(super) const fn is_shutdown(&self) -> bool {
    self.shutdown
  }

  pub(super) const fn shut_down(&mut self) {
    self.shutdown = true;
  }

  /// Whether a worker is still needed: the executor takes tasks, or tasks
  /// wait.
  pub(super) const fn needs_workers(&self) -> bool {
    !self.shutdown || self.pending > 0
  }

  /// Whether at least `parallelism` workers have a task or are on their way to
  /// one. A worker inside a managed blocking section is not active.
  pub(super) fn is_at_full_throttle(&self) -> bool {
    at_full_throttle(self.arrived, self.blocked, self.asleep, self.parallelism)
  }

  /// Counts the worker `slot`, whose thread comes for a task, as present. The
  /// thread that replaces a panicked one takes over a present worker.
  pub(super) fn arrive(&mut self, slot: usize) {
    if !self.slots[slot].arrived {
      self.slots[slot].arrived = true;
      self.arrived += 1;
      if !self.slots[slot].spawned {
        self.slots[slot].spawned = true;
        self.spawned += 1;
      }
      self.starting = self.starting.saturating_sub(1);
    }
  }

  /// Counts the worker `slot`, whose thread ends after shutdown, surplus
  /// retirement, or idle keep-alive timeout, as absent until another thread is
  /// spawned for it.
  pub(super) fn leave(&mut self, slot: usize) {
    if self.slots[slot].blocked {
      self.slots[slot].blocked = false;
      self.blocked -= 1;
    }
    if self.slots[slot].arrived {
      self.slots[slot].arrived = false;
      self.arrived -= 1;
    }
    if self.slots[slot].spawned {
      self.slots[slot].spawned = false;
      self.spawned -= 1;
    }
  }

  /// Retires a surplus worker on `slot` and returns `true` if a sleeping
  /// worker must be woken to serve still-pending tasks.
  pub(super) fn retire_surplus(&mut self, slot: usize) -> bool {
    self.leave(slot);
    if self.pending > 0 && wakes_peer(self.pending, self.asleep, self.signalled) {
      self.asleep -= 1;
      self.signalled += 1;
      return true;
    }
    false
  }

  /// Replaces a panicked worker thread on `slot` while the pool still needs
  /// workers, or retires `slot` immediately when the pool has surplus workers.
  /// Returns `(should_stop_loop, notify_one)`.
  pub(super) fn replace(&mut self, slot: usize, start: impl FnOnce(usize) -> io::Result<()>) -> (bool, bool) {
    if self.is_surplus() {
      let wakes = self.retire_surplus(slot);
      return (true, wakes);
    }
    if !self.needs_workers() || start(slot).is_err() {
      return (false, false);
    }
    if self.slots[slot].blocked {
      self.slots[slot].blocked = false;
      self.blocked -= 1;
    }
    if self.slots[slot].arrived {
      self.slots[slot].arrived = false;
      self.arrived -= 1;
    }
    if !self.slots[slot].spawned {
      self.slots[slot].spawned = true;
      self.spawned += 1;
    }
    self.starting += 1;
    (true, false)
  }

  /// Returns whether at least one worker thread is currently live or starting.
  pub(super) const fn has_live_worker(&self) -> bool {
    self.spawned > 0
  }

  /// Marks `slot` as entering a managed blocking section and compensates with
  /// a woken sleeper or newly spawned compensating worker when tasks are
  /// waiting and the effective limit allows it. Returns `true` when the caller
  /// should notify one sleeping worker.
  pub(super) fn enter_blocking(&mut self, slot: usize, start: impl FnOnce(usize) -> io::Result<()>) -> bool {
    if self.slots[slot].blocked {
      return false;
    }
    self.slots[slot].blocked = true;
    self.blocked += 1;
    if !self.needs_workers() || self.pending == 0 {
      return false;
    }
    if wakes_peer(self.pending, self.asleep, self.signalled) {
      self.asleep -= 1;
      self.signalled += 1;
      return true;
    }
    let unspawned = self.spawnable_slots();
    if spawns_worker(self.pending, self.asleep, self.signalled, self.starting, unspawned) {
      drop(self.try_spawn_worker(start));
    }
    false
  }

  /// Marks `slot` as leaving a managed blocking section. Returns `true` when
  /// sleeping surplus workers should be woken so they can retire and restore
  /// target parallelism.
  pub(super) fn exit_blocking(&mut self, slot: usize) -> bool {
    if !self.slots[slot].blocked {
      return false;
    }
    self.slots[slot].blocked = false;
    self.blocked -= 1;
    self.is_surplus() && self.asleep > 0
  }

  /// Queues `task` under the pool's lock, waking a sleeping worker or lazily
  /// starting a new worker thread via `start` on an idle or compensating slot
  /// (up to `effective_limit`). Returns `true` when the caller should notify
  /// one sleeping worker.
  pub(super) fn submit(
    &mut self,
    origin: Option<usize>,
    task: Task,
    start: impl FnOnce(usize) -> io::Result<()>,
  ) -> Result<bool, RejectedExecution> {
    if self.shutdown {
      return Err(RejectedExecution::new(task));
    }
    let next_pending = self.pending + 1;
    let wakes = wakes_peer(next_pending, self.asleep, self.signalled);
    if wakes {
      self.push_task(origin, task);
      self.asleep -= 1;
      self.signalled += 1;
      return Ok(true);
    }
    let unspawned = self.spawnable_slots();
    if spawns_worker(next_pending, self.asleep, self.signalled, self.starting, unspawned) {
      if let Err(error) = self.try_spawn_worker(start) {
        if !self.has_live_worker() {
          return Err(RejectedExecution::new(task).with_cause(Box::new(error)));
        }
      }
    }
    self.push_task(origin, task);
    Ok(false)
  }

  fn try_spawn_worker(&mut self, start: impl FnOnce(usize) -> io::Result<()>) -> io::Result<()> {
    let (slot, pushed) = match self.slots.iter().position(|slot| !slot.spawned) {
      | Some(slot) => (slot, false),
      | None if self.slots.len() < self.effective_limit() => {
        self.slots.push(Slot::default());
        (self.slots.len() - 1, true)
      },
      | None => return Ok(()),
    };
    match start(slot) {
      | Ok(()) => {
        self.slots[slot].spawned = true;
        self.spawned += 1;
        self.starting += 1;
        Ok(())
      },
      | Err(error) => {
        if pushed {
          self.slots.pop();
        }
        Err(error)
      },
    }
  }

  fn push_task(&mut self, origin: Option<usize>, task: Task) {
    self.submitted += 1;
    let ticket = (self.submitted, task);
    match origin {
      | Some(slot) => {
        self.slots[slot].local.push_back(ticket);
        self.pending_local += 1;
      },
      | None => self.outside.push_back(ticket),
    }
    self.pending += 1;
  }

  /// Takes the next task of the worker `slot`: from its own queue first (oldest
  /// under `FIFO`, newest under `LIFO`), or the oldest of all the others.
  /// Returns `None` when no task waits.
  ///
  /// It wakes nobody: each task that waits beside a sleeping worker has had
  /// its signal when it was queued.
  pub(super) fn claim(&mut self, slot: usize) -> Option<Task> {
    let own = self.slots[slot].local.len();
    let local = prefers_local(own, self.pending - own, self.slots[slot].streak);
    let source = if local { Some(slot) } else { self.oldest_foreign(slot) };
    let (_, task) = match source {
      | Some(from) if from == slot && self.peeking_mode == TaskPeekingMode::Lifo => {
        let ticket = self.slots[from].local.pop_back()?;
        self.pending_local -= 1;
        ticket
      },
      | Some(from) => {
        let ticket = self.slots[from].local.pop_front()?;
        self.pending_local -= 1;
        ticket
      },
      | None => self.outside.pop_front()?,
    };
    self.pending -= 1;
    self.slots[slot].streak = next_streak(self.slots[slot].streak, local);
    Some(task)
  }

  /// Counts the worker `slot`, which found no task, among the sleeping ones.
  pub(super) fn fall_asleep(&mut self, slot: usize) {
    self.slots[slot].streak = 0;
    self.asleep += 1;
  }

  /// Whether a sleeping worker sleeps on: no signal is left to answer, the
  /// executor takes tasks, and the pool does not hold surplus workers above
  /// its effective limit.
  pub(super) fn keeps_sleeping(&self) -> bool {
    self.signalled == 0 && !self.shutdown && !self.is_surplus()
  }

  /// Counts a sleeping worker as awake. It answers the signal, if there is
  /// one, or was woken by the shutdown.
  pub(super) const fn wake_up(&mut self) {
    if self.signalled > 0 {
      self.signalled -= 1;
    } else {
      self.asleep -= 1;
    }
  }

  /// The slot whose queue starts with the oldest task that is not in the
  /// queue of `slot`, or `None` when that task waits outside.
  fn oldest_foreign(&self, slot: usize) -> Option<usize> {
    if self.pending_local == self.slots[slot].local.len() {
      return None;
    }
    let outside = self.outside.front().map_or(u64::MAX, |(order, _)| *order);
    let peers = self.slots.iter().enumerate().filter(|(peer, _)| *peer != slot);
    let heads = peers.filter_map(|(peer, theirs)| theirs.local.front().map(|(order, _)| (*order, peer)));
    heads.min().filter(|(order, _)| *order < outside).map(|(_, peer)| peer)
  }
}
