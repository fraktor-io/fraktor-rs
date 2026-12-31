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
use core::time::Duration;

use fraktor_stream_domain::async_time::TimerSlot;

use super::{timer_registry::TimerRegistryState, SharedClock, StageTimers, TimerFiring, TimerHandler, TimerKey};
use crate::kernel::{
  fusing::TimerTasks,
  interpreter::GraphInterpreter,
  stage::StageLogic,
  sync::{Arc, LockCell},
};

/// Holds the timers of every timed stage of one [`GraphInterpreter`] and fires them.
///
/// Pekko's `TimerGraphStageLogic` asks the materializer's scheduler to send it a
/// `Scheduled(key, id)` message through an async callback, and runs `onTimer` only when the
/// key still maps to `id`. So does a stage that schedules through its [`StageTimers`] while an actor hosts
/// the interpreter: every timer is a task of its own on the scheduler of the system, and no other
/// event of the actor fires it.
///
/// An interpreter without an actor has no scheduler. There the timers wait in a queue, and the owner of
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

  /// Hands the timers over to the scheduler of `host`: those that wait already, with what is left of their
  /// delay, and from now on every timer when it is scheduled.
  pub(crate) fn bind(&self, host: TimerTasks) {
    let now = self.clock.now_nanos();
    let (waiting, previous) = self.state.with(|state| state.bind(host.clone()));
    drop(previous);
    for timer in waiting {
      let left = Duration::from_nanos(u64::try_from(timer.deadline.wrapping_sub(now)).unwrap_or(0));
      if let Err(error) = TimerRegistryState::arm(&self.state, &host, timer, left) {
        host.fail_stage(timer.stage_id, error);
      }
    }
  }

  /// Cancels every timer and drops their tasks, the handlers and the host outside internal locks.
  ///
  /// A destructor that panics keeps nothing, and its panic stays in here: the callers go on with the end of their
  /// stages, islands and actors.
  pub(crate) fn clear_all(&self) {
    self.state.with(TimerRegistryState::clear_all).discard();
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
  ///
  /// # Panics
  ///
  /// Goes on with the first panic of a destructor once every task and the handler are gone.
  pub fn detach(&self, stage_id: usize) {
    self.state.with(|state| state.detach(stage_id)).release();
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

  /// Delivers `firing` to its stage on `interpreter` and runs up to `event_limit` events;
  /// returns whether `onTimer` ran (`onInternalTimer`: only the active generation fires).
  ///
  /// As for a timer that an actor hosts, the whole firing is one async callback of the stage. So a stage that has
  /// stopped fires nothing, and one that `onTimer` ends has its handler back when it stops
  /// (`GraphInterpreter.scala:583-607`).
  pub fn deliver(&self, firing: TimerFiring, interpreter: &mut GraphInterpreter, event_limit: usize) -> bool {
    let timer = firing.timer();
    let mut fired = false;
    interpreter.invoke_stage_callback(timer.stage_id, |cx| {
      let outcome = TimerRegistryState::fire(&self.state, timer, cx);
      fired = outcome.is_some();
      outcome.unwrap_or(Ok(()))
    });
    if fired {
      interpreter.execute(event_limit);
    }
    fired
  }

  /// Returns the timer state of `key` of the stage at `stage_id`, if it was ever scheduled.
  #[must_use]
  pub fn slot(&self, stage_id: usize, key: TimerKey) -> Option<TimerSlot> {
    self.state.with(|state| state.slot(stage_id, key))
  }

  /// Returns the earliest deadline among the timers that wait in the queue, if any. The deadline of a
  /// timer that an actor hosts is known to the scheduler alone.
  #[must_use]
  pub fn next_deadline(&self) -> Option<i64> {
    let now = self.clock.now_nanos();
    self.state.with(|state| state.next_deadline(now))
  }

  /// Returns the number of timers that wait to fire, in the queue or as tasks of the scheduler.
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
