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

//! Locked state of a [`StageTimerRegistry`](super::StageTimerRegistry).

use alloc::{boxed::Box, collections::BTreeMap, vec::Vec};
use core::mem;

use fraktor_stream_kernel_domain::async_time::{TimerCadence, TimerSlot};

use super::{ScheduledTimer, TimerHandler, TimerKey};
use crate::kernel::sync::Arc;

type TimerWakeHook = Arc<dyn Fn() + Send + Sync>;

/// The timer slots, the queue and the attached handlers of every timed stage of a stream.
///
/// Only data moves in and out of this state; handlers are taken out before they run and
/// returned to the caller to drop, so no callback and no drop of a handler happens under
/// the lock.
pub(crate) struct TimerRegistryState {
  slots: BTreeMap<(usize, TimerKey), TimerSlot>,
  queue: Vec<ScheduledTimer>,
  handlers: BTreeMap<usize, Box<dyn TimerHandler>>,
  pub(crate) waker: Option<TimerWakeHook>,
  firing: Option<usize>,
  detached_while_firing: bool,
  next_seq: u64,
}

impl TimerRegistryState {
  pub(crate) const fn new() -> Self {
    Self {
      slots: BTreeMap::new(),
      queue: Vec::new(),
      handlers: BTreeMap::new(),
      waker: None,
      firing: None,
      detached_while_firing: false,
      next_seq: 0,
    }
  }

  pub(crate) fn clear_waker(&mut self) -> Option<TimerWakeHook> {
    self.waker.take()
  }

  pub(crate) fn clear_all(&mut self) -> (Option<TimerWakeHook>, Vec<Box<dyn TimerHandler>>) {
    self.queue.clear();
    self.slots.clear();
    if self.firing.is_some() {
      self.detached_while_firing = true;
    }
    let waker = self.waker.take();
    let handlers = mem::take(&mut self.handlers).into_values().collect();
    (waker, handlers)
  }

  pub(crate) fn waker_clone(&self) -> Option<TimerWakeHook> {
    self.waker.clone()
  }

  /// Schedules `key` of `stage_id`, replacing its active timer (`scheduleOnce`,
  /// `scheduleWithFixedDelay`, `scheduleAtFixedRate`): the queued firings of the old timer are cancelled.
  pub(crate) fn schedule(&mut self, stage_id: usize, key: TimerKey, deadline: i64, cadence: TimerCadence) {
    self.queue.retain(|timer| !timer.is_for(stage_id, key));
    let slot = self.slots.get(&(stage_id, key)).copied().unwrap_or_default();
    let (next, generation) = slot.schedule(cadence.is_repeating());
    self.slots.insert((stage_id, key), next);
    let seq = self.take_seq();
    self.queue.push(ScheduledTimer { stage_id, key, generation, deadline, cadence, seq });
  }

  /// Cancels `key` of `stage_id` (`cancelTimer`). A firing already taken out of the queue
  /// is dropped when delivered, because its generation is no longer active.
  pub(crate) fn cancel(&mut self, stage_id: usize, key: TimerKey) {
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
    self.handlers.insert(stage_id, handler)
  }

  /// Removes every timer and the handler of `stage_id` and returns the handler to drop.
  pub(crate) fn detach(&mut self, stage_id: usize) -> Option<Box<dyn TimerHandler>> {
    self.queue.retain(|timer| timer.stage_id != stage_id);
    self.slots.retain(|(owner, _), _| *owner != stage_id);
    if self.firing == Some(stage_id) {
      self.detached_while_firing = true;
    }
    self.handlers.remove(&stage_id)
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
        self.cancel(timer.stage_id, timer.key);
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
    if self.detached_while_firing {
      self.detached_while_firing = false;
      return Some(handler);
    }
    self.handlers.insert(stage_id, handler)
  }

  pub(crate) fn next_deadline(&self, now: i64) -> Option<i64> {
    self.queue.iter().min_by_key(|timer| timer.order(now)).map(|timer| timer.deadline)
  }

  /// Returns whether no stage scheduled a timer or attached a handler, and no waker is set.
  pub(crate) fn is_empty(&self) -> bool {
    self.slots.is_empty() && self.queue.is_empty() && self.handlers.is_empty() && self.waker.is_none()
  }

  pub(crate) fn queued(&self) -> usize {
    self.queue.len()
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
