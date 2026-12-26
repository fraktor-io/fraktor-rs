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

//! The workers of a [`ForkJoinExecutor`](super::ForkJoinExecutor): who runs,
//! sleeps, starts, or is blocked. All of it is behind the pool's lock.

use std::io;

use super::{
  fork_join_decision::{at_full_throttle, effective_limit, spawns_worker, wakes_peer},
  pool_gate::{PoolView, WorkerCounts},
};

#[cfg(test)]
#[path = "fork_join_state_test.rs"]
mod tests;

/// What the pool knows of one worker: whether a thread is spawned for it,
/// whether that thread has entered the worker loop yet, whether it is inside a
/// managed [`blocking`](super::blocking) section, and whether its queue may
/// hold tasks.
///
/// Only the callbacks of a worker submit to its queue. So the queue of a worker
/// that went to sleep or ended with no task waiting stays empty until the
/// worker has a task again, and nobody has to look into it.
#[derive(Default)]
struct Slot {
  spawned: bool,
  arrived: bool,
  blocked: bool,
  may_hold_tasks: bool,
}

/// The workers of a [`ForkJoinExecutor`](super::ForkJoinExecutor). Its steps
/// are the ones under the pool's lock in
/// `crates/actor/adaptor-std/specs/impl/std_fork_join_handover_impl.qnt`. A
/// `waiting` they are given is what the caller has just counted in the queues.
pub(super) struct ForkJoinState {
  parallelism: usize,
  max_pool_size: usize,
  minimum_runnable: usize,
  slots: Vec<Slot>,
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
  pub(super) fn with_limits(parallelism: usize, max_pool_size: usize, minimum_runnable: usize) -> Self {
    let max_pool_size = max_pool_size.max(parallelism);
    Self {
      parallelism,
      max_pool_size,
      minimum_runnable,
      slots: (0..parallelism).map(|_| Slot::default()).collect(),
      asleep: 0,
      signalled: 0,
      starting: 0,
      spawned: 0,
      arrived: 0,
      blocked: 0,
      shutdown: false,
    }
  }

  /// What the gate shows of this state.
  pub(super) fn view(&self) -> PoolView {
    let unspawned = self.spawnable_slots();
    let counts = WorkerCounts { asleep: self.asleep, signalled: self.signalled, starting: self.starting, unspawned };
    PoolView::new(&counts).closed(self.shutdown).surplus(self.is_surplus()).full(self.is_at_full_throttle())
  }

  /// The slots whose queues may hold tasks.
  pub(super) fn slots_with_tasks(&self) -> impl Iterator<Item = usize> + '_ {
    self.slots.iter().enumerate().filter(|(_, slot)| slot.may_hold_tasks).map(|(place, _)| place)
  }

  /// The most workers the pool may have, given the workers that are blocked now.
  pub(super) const fn effective_limit(&self) -> usize {
    effective_limit(self.parallelism, self.max_pool_size, self.minimum_runnable, self.blocked)
  }

  /// Whether the pool currently has more spawned workers than its target
  /// `effective_limit`.
  pub(super) const fn is_surplus(&self) -> bool {
    self.spawned > self.effective_limit()
  }

  const fn spawnable_slots(&self) -> usize {
    self.effective_limit().saturating_sub(self.spawned)
  }

  pub(super) const fn is_shutdown(&self) -> bool {
    self.shutdown
  }

  pub(super) const fn shut_down(&mut self) {
    self.shutdown = true;
  }

  /// Whether at least `parallelism` workers have a task or are on their way to
  /// one. A worker inside a managed blocking section is not active.
  const fn is_at_full_throttle(&self) -> bool {
    at_full_throttle(self.arrived, self.blocked, self.asleep, self.parallelism)
  }

  /// Counts the worker `slot`, whose thread comes for its first task, as
  /// present. The thread that replaces a panicked one takes over a present
  /// worker.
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

  /// Notes that the worker `slot` goes on with a task, whose callback may
  /// submit more.
  pub(super) fn go_on(&mut self, slot: usize) {
    self.slots[slot].may_hold_tasks = true;
  }

  /// Counts the worker `slot`, whose thread ends after shutdown, surplus
  /// retirement, or idle keep-alive timeout, as absent until another thread is
  /// spawned for it.
  pub(super) fn leave(&mut self, slot: usize, waiting: usize) {
    self.unblock(slot);
    if self.slots[slot].arrived {
      self.slots[slot].arrived = false;
      self.arrived -= 1;
    }
    if self.slots[slot].spawned {
      self.slots[slot].spawned = false;
      self.spawned -= 1;
    }
    self.slots[slot].may_hold_tasks &= waiting > 0;
  }

  /// Replaces a panicked worker thread on `slot` while the executor takes
  /// tasks or some wait, or retires `slot` when the pool has a worker too many.
  /// Returns whether the panicked thread ends, and whether to notify one
  /// sleeping worker.
  pub(super) fn replace(
    &mut self,
    slot: usize,
    waiting: usize,
    start: impl FnOnce(usize) -> io::Result<()>,
  ) -> (bool, bool) {
    if self.is_surplus() {
      self.leave(slot, waiting);
      return (true, self.summon(waiting, start).unwrap_or(false));
    }
    if (self.shutdown && waiting == 0) || start(slot).is_err() {
      return (false, false);
    }
    self.unblock(slot);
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

  fn unblock(&mut self, slot: usize) {
    if self.slots[slot].blocked {
      self.slots[slot].blocked = false;
      self.blocked -= 1;
    }
  }

  /// Returns whether at least one worker thread is currently live or starting.
  pub(super) const fn has_live_worker(&self) -> bool {
    self.spawned > 0
  }

  /// Marks `slot` as entering a managed blocking section, and finds another
  /// worker for the tasks that wait. Returns whether to notify one sleeping
  /// worker.
  pub(super) fn enter_blocking(
    &mut self,
    slot: usize,
    waiting: usize,
    start: impl FnOnce(usize) -> io::Result<()>,
  ) -> bool {
    if self.slots[slot].blocked {
      return false;
    }
    self.slots[slot].blocked = true;
    self.blocked += 1;
    self.summon(waiting, start).unwrap_or(false)
  }

  /// Marks `slot` as leaving a managed blocking section. Returns `true` when
  /// sleeping surplus workers should be woken so they can retire and restore
  /// target parallelism.
  pub(super) fn exit_blocking(&mut self, slot: usize) -> bool {
    if !self.slots[slot].blocked {
      return false;
    }
    self.unblock(slot);
    self.is_surplus() && self.asleep > 0
  }

  /// Finds one more worker for `waiting` tasks: signals a sleeping one, or
  /// starts a thread via `start` on an idle or compensating slot (up to
  /// `effective_limit`). Neither happens when enough workers are on their way.
  /// Returns whether to notify one sleeping worker.
  ///
  /// # Errors
  ///
  /// Returns why the thread did not start when no other worker is live. The
  /// tasks have nobody to run them then.
  pub(super) fn summon(&mut self, waiting: usize, start: impl FnOnce(usize) -> io::Result<()>) -> io::Result<bool> {
    if wakes_peer(waiting, self.asleep, self.signalled) {
      self.asleep -= 1;
      self.signalled += 1;
      return Ok(true);
    }
    if spawns_worker(waiting, self.asleep, self.signalled, self.starting, self.spawnable_slots()) {
      let started = self.try_spawn_worker(start);
      if !self.has_live_worker() {
        started?;
      }
    }
    Ok(false)
  }

  fn try_spawn_worker(&mut self, start: impl FnOnce(usize) -> io::Result<()>) -> io::Result<()> {
    let slot = self.slots.iter().position(|slot| !slot.spawned).unwrap_or(self.slots.len());
    start(slot)?;
    if slot == self.slots.len() {
      self.slots.push(Slot::default());
    }
    self.slots[slot].spawned = true;
    self.spawned += 1;
    self.starting += 1;
    Ok(())
  }

  /// Counts the worker `slot`, which found no task in any queue, among the
  /// sleeping ones.
  pub(super) fn fall_asleep(&mut self, slot: usize) {
    self.slots[slot].may_hold_tasks = false;
    self.asleep += 1;
  }

  /// Whether a sleeping worker sleeps on: no signal is left to answer, the
  /// executor takes tasks, and the pool does not hold surplus workers above
  /// its effective limit.
  pub(super) const fn keeps_sleeping(&self) -> bool {
    self.signalled == 0 && !self.shutdown && !self.is_surplus()
  }

  /// Counts a sleeping worker as awake. It answers the signal, if there is
  /// one, or was woken by the shutdown. The signal stood for a look at the
  /// queues, so the worker has to go through them now.
  pub(super) const fn wake_up(&mut self) {
    if self.signalled > 0 {
      self.signalled -= 1;
    } else {
      self.asleep -= 1;
    }
  }
}
