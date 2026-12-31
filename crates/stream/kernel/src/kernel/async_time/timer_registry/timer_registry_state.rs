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

//! Locked state of a [`StageTimerRegistry`](crate::kernel::async_time::StageTimerRegistry).

use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  vec::Vec,
};
use core::{mem, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_stream_domain::async_time::{TimerCadence, TimerSlot};

use super::ReleasedTimers;
use crate::kernel::{
  async_time::{ScheduledTimer, TimerHandler, TimerKey},
  error::StreamError,
  fusing::{TimerTask, TimerTasks},
  stage::StageContext,
  sync::{Arc, LockCell},
};

/// The scheduler tasks of the active timers (`keyToTimers`, `GraphStage.scala:1955`).
type Tasks = BTreeMap<(usize, TimerKey), TimerTask>;

/// The timer slots, the tasks or the queue, and the attached handlers of every timed stage of a stream.
///
/// An actor that hosts the stream registers a task for every timer with the scheduler of the system. The
/// owner of a stream without an actor takes the due timers out of the queue, on a clock of its own.
///
/// Only data moves in and out of this state; handlers are taken out before they run, and
/// handlers and tasks are returned to the caller to drop, so no callback, no call of the scheduler
/// and no drop of a handler happens under the lock.
pub(crate) struct TimerRegistryState {
  slots: BTreeMap<(usize, TimerKey), TimerSlot>,
  queue: Vec<ScheduledTimer>,
  tasks: Tasks,
  handlers: BTreeMap<usize, Box<dyn TimerHandler>>,
  detached: BTreeSet<usize>,
  closed: bool,
  host: Option<TimerTasks>,
  firing: Option<usize>,
  detached_while_firing: bool,
  next_seq: u64,
}

impl TimerRegistryState {
  pub(crate) const fn new() -> Self {
    Self {
      slots: BTreeMap::new(),
      queue: Vec::new(),
      tasks: BTreeMap::new(),
      handlers: BTreeMap::new(),
      detached: BTreeSet::new(),
      closed: false,
      host: None,
      firing: None,
      detached_while_firing: false,
      next_seq: 0,
    }
  }

  /// Hosts the timers on `host` and returns those that wait in the queue, for [`arm`](Self::arm).
  pub(crate) fn bind(&mut self, host: TimerTasks) -> (Vec<ScheduledTimer>, Option<TimerTasks>) {
    if self.closed {
      return (Vec::new(), Some(host));
    }
    (mem::take(&mut self.queue), self.host.replace(host))
  }

  /// Ends every timer for good and returns the tasks, the handlers and the host to release.
  pub(crate) fn clear_all(&mut self) -> ReleasedTimers {
    self.closed = true;
    self.queue.clear();
    self.slots.clear();
    if self.firing.is_some() {
      self.detached_while_firing = true;
    }
    let handlers = mem::take(&mut self.handlers).into_values().collect();
    ReleasedTimers::new(mem::take(&mut self.tasks), handlers, self.host.take())
  }

  /// Starts a timer for `key` of `stage_id`, which has none after [`cancel`](Self::cancel). With a host
  /// the caller [arms](Self::arm) the returned timer. Otherwise the timer waits in the queue.
  ///
  /// Ignores registrations for a stage that has already detached (`afterPostStop`) or after the
  /// registry has been cleared, so a retained [`StageTimers`](crate::kernel::async_time::StageTimers) handle cannot
  /// leak an active scheduler task or queue entry.
  pub(crate) fn schedule(
    &mut self,
    stage_id: usize,
    key: TimerKey,
    deadline: i64,
    cadence: TimerCadence,
  ) -> Option<(TimerTasks, ScheduledTimer)> {
    if self.closed || self.detached.contains(&stage_id) {
      return None;
    }
    let slot = self.slots.get(&(stage_id, key)).copied().unwrap_or_default();
    let (next, generation) = slot.schedule(cadence.is_repeating());
    self.slots.insert((stage_id, key), next);
    let seq = self.take_seq();
    let timer = ScheduledTimer { stage_id, key, generation, deadline, cadence, seq };
    if let Some(host) = &self.host {
      return Some((host.clone(), timer));
    }
    self.queue.push(timer);
    None
  }

  /// Registers the task of `timer` with the scheduler of `host`, outside the lock of `registry`: the task
  /// may run at once.
  pub(crate) fn arm(
    registry: &Arc<LockCell<Self>>,
    host: &TimerTasks,
    timer: ScheduledTimer,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    let state = Arc::downgrade(registry);
    let fire = move |cx: &mut StageContext<'_>| match state.upgrade() {
      | Some(registry) => Self::fire(&registry, timer, cx).unwrap_or(Ok(())),
      | None => Ok(()),
    };
    match host.schedule(timer.stage_id, delay, timer.cadence, fire) {
      | Ok(task) => {
        let unused = registry.with(|state| state.keep_task(timer, task));
        drop(unused);
        Ok(())
      },
      | Err(error) => {
        let replaced = registry.with(|state| state.cancel_generation(timer));
        drop(replaced);
        Err(error)
      },
    }
  }

  /// Runs `onTimer` for one firing of `timer`, unless the timer was cancelled or replaced in the meantime
  /// (`onInternalTimer`, `GraphStage.scala:1966-1975`). Returns `None` when it did not run.
  ///
  /// The handler goes back also when `onTimer` panics, which fails the stage. So the end of the stage drops it like
  /// every other handler, and not the unwinding, where a second panic would abort the process.
  pub(crate) fn fire(
    registry: &LockCell<Self>,
    timer: ScheduledTimer,
    cx: &mut StageContext<'_>,
  ) -> Option<Result<(), StreamError>> {
    let (handler, spent) = registry.with(|state| (state.deliver(timer), state.take_spent_task(timer)));
    // Pekko only forgets the task of a timer that has fired, so its cancellation cannot fail the stage.
    StreamError::run_cleanup(move || spent);
    let mut handler = handler?;
    let outcome = StreamError::catching(|| handler.on_timer(cx, timer.key)).flatten();
    let dropped = registry.with(|state| state.restore(timer.stage_id, handler));
    StreamError::run_cleanup(move || dropped);
    Some(outcome)
  }

  fn is_current(&self, timer: ScheduledTimer) -> bool {
    self.slot(timer.stage_id, timer.key).is_some_and(|slot| slot.is_current(timer.generation))
  }

  /// Keeps the task of `timer`, or returns it when the timer is over already.
  fn keep_task(&mut self, timer: ScheduledTimer, task: TimerTask) -> Option<TimerTask> {
    if !self.closed && !self.detached.contains(&timer.stage_id) && self.is_current(timer) {
      self.tasks.insert((timer.stage_id, timer.key), task)
    } else {
      Some(task)
    }
  }

  fn cancel_generation(&mut self, timer: ScheduledTimer) -> Option<TimerTask> {
    if self.is_current(timer) {
      self.cancel(timer.stage_id, timer.key)
    } else {
      None
    }
  }

  /// Takes the task of a key that has no active timer any more.
  fn take_spent_task(&mut self, timer: ScheduledTimer) -> Option<TimerTask> {
    if self.is_active(timer.stage_id, timer.key) {
      None
    } else {
      self.tasks.remove(&(timer.stage_id, timer.key))
    }
  }

  /// Cancels `key` of `stage_id` (`cancelTimer`) and returns its task, whose drop cancels it. A firing
  /// that is already on its way is dropped when delivered, because its generation is no longer active.
  pub(crate) fn cancel(&mut self, stage_id: usize, key: TimerKey) -> Option<TimerTask> {
    self.deactivate(stage_id, key);
    self.tasks.remove(&(stage_id, key))
  }

  fn deactivate(&mut self, stage_id: usize, key: TimerKey) {
    self.queue.retain(|timer| !timer.is_for(stage_id, key));
    if let Some(slot) = self.slots.get(&(stage_id, key)).copied() {
      self.slots.insert((stage_id, key), slot.cancel());
    }
  }

  pub(crate) fn slot(&self, stage_id: usize, key: TimerKey) -> Option<TimerSlot> {
    self.slots.get(&(stage_id, key)).copied()
  }

  pub(crate) fn is_active(&self, stage_id: usize, key: TimerKey) -> bool {
    self.slots.get(&(stage_id, key)).is_some_and(|slot| slot.is_active())
  }

  pub(crate) fn attach(&mut self, stage_id: usize, handler: Box<dyn TimerHandler>) -> Option<Box<dyn TimerHandler>> {
    if self.closed {
      return Some(handler);
    }
    self.detached.remove(&stage_id);
    self.handlers.insert(stage_id, handler)
  }

  /// Removes every timer and the handler of `stage_id` and returns the tasks and the handler to release
  /// (`afterPostStop`, `GraphStage.scala:1986-1992`).
  pub(crate) fn detach(&mut self, stage_id: usize) -> ReleasedTimers {
    self.detached.insert(stage_id);
    self.queue.retain(|timer| timer.stage_id != stage_id);
    self.slots.retain(|(owner, _), _| *owner != stage_id);
    if self.firing == Some(stage_id) {
      self.detached_while_firing = true;
    }
    let (own, others) = mem::take(&mut self.tasks).into_iter().partition(|((owner, _), _)| *owner == stage_id);
    self.tasks = others;
    ReleasedTimers::new(own, self.handlers.remove(&stage_id).into_iter().collect(), None)
  }

  /// Takes the first `limit` firings due at `now` out of the queue in firing order; a repeating
  /// timer is requeued only after selection so catch-up takes at most one turn per key per batch.
  pub(crate) fn drain_due(&mut self, now: i64, limit: usize) -> Vec<ScheduledTimer> {
    let mut due: Vec<ScheduledTimer> = self.queue.iter().copied().filter(|timer| timer.is_due(now)).collect();
    due.sort_by_key(|timer| timer.order(now));
    due.truncate(limit);
    self.queue.retain(|timer| !due.iter().any(|taken| taken.seq == timer.seq));
    for timer in &due {
      if let Some(deadline) = timer.cadence.next_deadline(timer.deadline, now) {
        let seq = self.take_seq();
        self.queue.push(ScheduledTimer { deadline, seq, ..*timer });
      }
    }
    due
  }

  /// Delivers `timer`: when its generation is still active, takes the stage's handler
  /// out for the caller to run (`onInternalTimer`). A stage that detached has no handler to
  /// run, so a timer it scheduled afterwards through a kept handle is cancelled instead of
  /// repeating forever.
  pub(crate) fn deliver(&mut self, timer: ScheduledTimer) -> Option<Box<dyn TimerHandler>> {
    let slot = self.slots.get(&(timer.stage_id, timer.key)).copied()?;
    let (next, fires) = slot.deliver(timer.generation);
    self.slots.insert((timer.stage_id, timer.key), next);
    if !fires {
      return None;
    }
    let Some(handler) = self.handlers.remove(&timer.stage_id) else {
      if self.firing != Some(timer.stage_id) {
        self.deactivate(timer.stage_id, timer.key);
      }
      return None;
    };
    self.firing = Some(timer.stage_id);
    self.detached_while_firing = false;
    Some(handler)
  }

  /// Puts the handler back after it ran, or returns it to drop when its stage detached
  /// while it ran.
  pub(crate) fn restore(&mut self, stage_id: usize, handler: Box<dyn TimerHandler>) -> Option<Box<dyn TimerHandler>> {
    self.firing = None;
    if self.detached_while_firing || self.closed || self.detached.contains(&stage_id) {
      self.detached_while_firing = false;
      return Some(handler);
    }
    self.handlers.insert(stage_id, handler)
  }

  pub(crate) fn next_deadline(&self, now: i64) -> Option<i64> {
    self.queue.iter().min_by_key(|timer| timer.order(now)).map(|timer| timer.deadline)
  }

  /// Returns whether no stage scheduled a timer or attached a handler, and no actor hosts the timers.
  pub(crate) fn is_empty(&self) -> bool {
    self.slots.is_empty() && self.queued() == 0 && self.handlers.is_empty() && self.host.is_none()
  }

  pub(crate) fn queued(&self) -> usize {
    self.queue.len() + self.tasks.len()
  }

  pub(crate) fn has_handler(&self, stage_id: usize) -> bool {
    self.handlers.contains_key(&stage_id)
  }

  fn take_seq(&mut self) -> u64 {
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    seq
  }
}

impl Drop for TimerRegistryState {
  /// Nobody ended the registry of a graph that never ran, so its handlers are still here.
  fn drop(&mut self) {
    self.clear_all().discard();
  }
}
