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

//! Timers of the timed stages of one interpreter (`TimerGraphStageLogic` + materializer scheduler).

use alloc::{boxed::Box, vec::Vec};

use fraktor_stream_kernel_domain::async_time::TimerSlot;

use super::{SharedClock, StageTimers, TimerFiring, TimerHandler, TimerKey, TimerRegistryState};
use crate::kernel::{
  interpreter::GraphInterpreter,
  stage::StageLogic,
  sync::{Arc, LockCell},
};

/// Holds the timers of every timed stage of one [`GraphInterpreter`] and fires them.
///
/// Pekko's `TimerGraphStageLogic` asks the materializer's scheduler to send it a
/// `Scheduled(key, id)` message through an async callback, and runs `onTimer` only when the
/// key still maps to `id`. Here a stage schedules through its [`StageTimers`]; the owner of
/// the interpreter calls [`fire_due`](Self::fire_due) when the clock has advanced. The
/// firings due at that moment are taken out together, like messages already sent, and
/// each runs only if its generation is still active when its turn comes, so a timer
/// cancelled by an earlier firing of the same batch does not run.
#[derive(Clone)]
pub struct StageTimerRegistry {
  state: Arc<LockCell<TimerRegistryState>>,
  clock: SharedClock,
}

impl StageTimerRegistry {
  /// Creates an empty registry reading time from `clock`.
  #[must_use]
  pub fn new(clock: SharedClock) -> Self {
    Self { state: Arc::new(LockCell::new(TimerRegistryState::new())), clock }
  }

  /// Returns the clock of the registry.
  #[must_use]
  pub const fn clock(&self) -> &SharedClock {
    &self.clock
  }

  /// Registers a waker invoked whenever a stage schedules a timer.
  pub(crate) fn set_waker(&self, waker: Arc<dyn Fn() + Send + Sync>) {
    let trigger = waker.clone();
    let (previous, has_queued) = self.state.with(|state| (state.waker.replace(waker), state.queued() > 0));
    drop(previous);
    if has_queued {
      trigger();
    }
  }

  /// Clears the registered timer waker, dropping it outside internal locks.
  pub(crate) fn clear_waker(&self) {
    let previous = self.state.with(TimerRegistryState::clear_waker);
    drop(previous);
  }

  /// Cancels all queued timers and drops the waker and all handlers outside internal locks.
  pub(crate) fn clear_all(&self) {
    let (waker, handlers) = self.state.with(TimerRegistryState::clear_all);
    drop(waker);
    drop(handlers);
  }

  /// Returns whether this is the last handle of a registry that no stage uses: nothing is registered
  /// in it, and no other registry handle or [`StageTimers`] can register anything later.
  pub(crate) fn is_unused(&self) -> bool {
    Arc::strong_count(&self.state) == 1
      && Arc::weak_count(&self.state) == 0
      && self.state.with(|state| state.is_empty())
  }

  /// Returns the timer handle of the stage at `stage_id` of the interpreter.
  #[must_use]
  pub fn stage_timers(&self, stage_id: usize) -> StageTimers {
    StageTimers::new(Arc::downgrade(&self.state), self.clock.clone(), stage_id)
  }

  /// Attaches the `onTimer` handler of the stage at `stage_id`.
  pub fn attach(&self, stage_id: usize, handler: Box<dyn TimerHandler>) {
    let previous = self.state.with(|state| state.attach(stage_id, handler));
    drop(previous);
  }

  /// Makes `logic`, the stage at `stage_id`, a timed stage: attaches its `onTimer`
  /// `handler` and releases its timers when the stage stops (`afterPostStop`).
  pub fn install(&self, logic: &mut StageLogic, stage_id: usize, handler: Box<dyn TimerHandler>) {
    self.attach(stage_id, handler);
    let timers = self.stage_timers(stage_id);
    logic.set_post_stop(move || timers.release());
  }

  /// Removes every timer and the handler of the stage at `stage_id` (`afterPostStop`).
  pub fn detach(&self, stage_id: usize) {
    let handler = self.state.with(|state| state.detach(stage_id));
    drop(handler);
  }

  /// Fires the timers due now on `interpreter`, running up to `event_limit` events after
  /// each firing, and returns the number of `onTimer` calls.
  ///
  /// One call delivers one batch: a timer that a callback schedules already due, or a
  /// repeating timer whose interval elapsed during the delivery, waits for the next call, so
  /// the caller always gets control back.
  pub fn fire_due(&self, interpreter: &mut GraphInterpreter, event_limit: usize) -> usize {
    self.take_due().into_iter().filter(|firing| self.deliver(*firing, interpreter, event_limit)).count()
  }

  /// Takes the timers due now out of the queue, in firing order, like the messages the
  /// scheduler sends; a repeating timer is queued again.
  #[must_use]
  pub fn take_due(&self) -> Vec<TimerFiring> {
    let now = self.clock.now_nanos();
    self.state.with(|state| state.drain_due(now, usize::MAX)).into_iter().map(TimerFiring::new).collect()
  }

  /// Takes the first timer due now out of the queue, leaving the others due for a later turn.
  pub(crate) fn take_next_due(&self) -> Option<TimerFiring> {
    let now = self.clock.now_nanos();
    self.state.with(|state| state.drain_due(now, 1)).pop().map(TimerFiring::new)
  }

  /// Delivers `firing` to its stage on `interpreter` and runs up to `event_limit` events;
  /// returns whether `onTimer` ran (`onInternalTimer`: only the active generation fires).
  pub fn deliver(&self, firing: TimerFiring, interpreter: &mut GraphInterpreter, event_limit: usize) -> bool {
    let timer = firing.timer();
    let Some(mut handler) = self.state.with(|state| state.deliver(timer)) else {
      return false;
    };
    interpreter.invoke_stage_callback(timer.stage_id, |cx| handler.on_timer(cx, timer.key));
    let dropped = self.state.with(|state| state.restore(timer.stage_id, handler));
    drop(dropped);
    interpreter.execute(event_limit);
    true
  }

  /// Returns the timer state of `key` of the stage at `stage_id`, if it was ever scheduled.
  #[must_use]
  pub fn slot(&self, stage_id: usize, key: TimerKey) -> Option<TimerSlot> {
    self.state.with(|state| state.slot(stage_id, key))
  }

  /// Returns the earliest deadline among the queued timers, if any.
  #[must_use]
  pub fn next_deadline(&self) -> Option<i64> {
    let now = self.clock.now_nanos();
    self.state.with(|state| state.next_deadline(now))
  }

  /// Returns the number of queued timer firings.
  #[must_use]
  pub fn queued(&self) -> usize {
    self.state.with(|state| state.queued())
  }

  /// Returns whether a handler is attached for `stage_id`.
  #[must_use]
  pub fn has_handler(&self, stage_id: usize) -> bool {
    self.state.with(|state| state.has_handler(stage_id))
  }
}
