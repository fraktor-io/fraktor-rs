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

//! Execution shell managed by [`ActorGraphInterpreter`](super::ActorGraphInterpreter)
//! (`ActorGraphInterpreter.scala:681-943`).

use alloc::{string::String, vec::Vec};
use core::{fmt, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;

use crate::{
  async_time::{SharedClock, StageTimerRegistry},
  kernel::{error::StreamError, interpreter::GraphInterpreter, shape::InletId, sync::Arc},
};

#[cfg(test)]
#[path = "graph_interpreter_shell_test.rs"]
mod tests;

/// Represents a single fused graph interpreter shell hosted inside an island actor.
pub struct GraphInterpreterShell {
  id: u64,
  name: String,
  initialized: bool,
  completed: bool,
  aborted_with: Option<StreamError>,
  post_stop_invoked: bool,
  interpreter: Option<GraphInterpreter>,
  timers: Option<StageTimerRegistry>,
  clock: Option<SharedClock>,
  cancel_deadlines: Vec<(usize, InletId, i64)>,
}

impl fmt::Debug for GraphInterpreterShell {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("GraphInterpreterShell").field("id", &self.id).field("name", &self.name).finish_non_exhaustive()
  }
}

impl GraphInterpreterShell {
  /// Creates a new uninitialized shell with `id` and `name`.
  #[must_use]
  pub fn new(id: u64, name: impl Into<String>) -> Self {
    Self {
      id,
      name: name.into(),
      initialized: false,
      completed: false,
      aborted_with: None,
      post_stop_invoked: false,
      interpreter: None,
      timers: None,
      clock: None,
      cancel_deadlines: Vec::new(),
    }
  }

  /// Creates a new uninitialized shell hosting a live [`GraphInterpreter`].
  #[must_use]
  pub fn with_interpreter(id: u64, name: impl Into<String>, interpreter: GraphInterpreter) -> Self {
    Self { interpreter: Some(interpreter), ..Self::new(id, name) }
  }

  /// Attaches a [`StageTimerRegistry`] to this shell so due stage timers are driven automatically.
  #[must_use]
  pub fn with_timers(mut self, timers: StageTimerRegistry) -> Self {
    self.clock = Some(timers.clock().clone());
    self.timers = Some(timers);
    self
  }

  /// Sets the clock that times the shell's `AfterDelay` cancellations when it has no timers.
  #[must_use]
  pub(crate) fn with_clock(mut self, clock: SharedClock) -> Self {
    self.clock.get_or_insert(clock);
    self
  }

  /// Returns the shell identifier.
  #[must_use]
  pub const fn id(&self) -> u64 {
    self.id
  }

  /// Returns the shell's diagnostic name.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns whether this shell hosts a live [`GraphInterpreter`].
  #[must_use]
  pub const fn has_interpreter(&self) -> bool {
    self.interpreter.is_some()
  }

  /// Returns whether this shell has completed `init`.
  #[must_use]
  pub const fn is_initialized(&self) -> bool {
    self.initialized
  }

  /// Returns whether this shell has finished normally or been aborted.
  #[must_use]
  pub const fn is_completed(&self) -> bool {
    self.completed
  }

  /// Returns whether `post_stop` was invoked on this shell.
  #[must_use]
  pub const fn is_post_stop_invoked(&self) -> bool {
    self.post_stop_invoked
  }

  /// Returns the abort error if this shell was terminated abruptly.
  #[must_use]
  pub const fn aborted_with(&self) -> Option<&StreamError> {
    self.aborted_with.as_ref()
  }

  /// Initializes this shell and its hosted [`GraphInterpreter`], if any.
  pub fn init(&mut self) {
    self.initialized = true;
    if let Some(interpreter) = self.interpreter.as_mut() {
      interpreter.init();
    }
  }

  /// Marks this shell as completed normally and invokes its `post_stop` cleanup.
  pub fn complete(&mut self) {
    self.completed = true;
    self.post_stop_invoked = true;
    if let Some(interpreter) = self.interpreter.as_mut() {
      interpreter.finish();
    }
    if let Some(timers) = self.timers.as_ref() {
      timers.clear_all();
    }
  }

  /// Aborts this shell with `error`, invoking `post_stop` even if it was still uninitialized
  /// (`ActorGraphInterpreter.scala:887-942`).
  pub fn try_abort(&mut self, error: StreamError) {
    if !self.completed {
      self.completed = true;
      self.aborted_with = Some(error.clone());
      self.post_stop_invoked = true;
      if let Some(interpreter) = self.interpreter.as_mut() {
        interpreter.try_abort(error);
      }
      if let Some(timers) = self.timers.as_ref() {
        timers.clear_all();
      }
    }
  }

  pub(crate) fn bind_wakers(&self, async_waker: Arc<dyn Fn() + Send + Sync>, timer_waker: Arc<dyn Fn() + Send + Sync>) {
    if let Some(interpreter) = self.interpreter.as_ref() {
      interpreter.bind_async_waker(async_waker);
    }
    if let Some(timers) = self.timers.as_ref() {
      timers.set_waker(timer_waker);
    }
  }

  pub(crate) fn clear_wakers(&self) {
    if let Some(interpreter) = self.interpreter.as_ref() {
      interpreter.clear_async_waker();
    }
    if let Some(timers) = self.timers.as_ref() {
      timers.clear_waker();
    }
  }

  /// Runs due timers, queued async inputs and pending events within `budget` and returns what it
  /// spent: each timer, input or lazy stage-actor message that runs costs one plus the events it
  /// runs (`AsyncInput.execute`, `runBatch`). An input of a stopped stage is dropped free, so it
  /// never strands live inputs. At most `budget` due timers are dequeued per step, delivered or
  /// not, so the actor regains control within its turn.
  pub(crate) fn drive_step(&mut self, budget: usize, fire_timers: bool) -> usize {
    let Some(interp) = self.interpreter.as_mut() else {
      return 0;
    };
    interp.clear_async_wake();
    let start = interp.executed_events();
    let mut handlers = 0;
    let spent = |interp: &GraphInterpreter, handlers: usize| handlers + interp.executed_events().wrapping_sub(start);
    if let Some(timers) = self.timers.as_ref().filter(|_| fire_timers) {
      let mut dequeued = 0;
      while dequeued < budget && spent(interp, handlers) < budget {
        let Some(firing) = timers.take_next_due() else {
          break;
        };
        dequeued += 1;
        let rem = budget - spent(interp, handlers);
        handlers += usize::from(timers.deliver(firing, interp, rem - 1));
      }
    }
    if let Some(now) = self.clock.as_ref().filter(|_| fire_timers).map(SharedClock::now_nanos) {
      while spent(interp, handlers) < budget {
        let Some(due) = self.cancel_deadlines.iter().position(|(_, _, deadline)| deadline.wrapping_sub(now) <= 0)
        else {
          break;
        };
        let (stage, inlet, _) = self.cancel_deadlines.remove(due);
        let rem = budget - spent(interp, handlers);
        if interp.fire_cancellation_timer(stage, inlet) {
          handlers += 1;
          interp.execute(rem - 1);
        }
      }
    }
    while spent(interp, handlers) < budget && !interp.async_inputs().is_empty() {
      let rem = budget - spent(interp, handlers);
      handlers += interp.run_next_async_input(rem - 1).unwrap_or(0);
    }
    let rem = budget.saturating_sub(spent(interp, handlers));
    if rem > 0 {
      interp.execute(rem);
    }
    let spent = spent(interp, handlers);
    self.track_cancellation_deadlines();
    spent
  }

  /// Gives every new `AfterDelay` cancellation its own deadline and forgets the ones whose inlet
  /// fired or terminated (`GraphStage.scala:775-789`). Without a clock they never fire.
  fn track_cancellation_deadlines(&mut self) {
    let (Some(interp), Some(clock)) = (self.interpreter.as_ref(), self.clock.as_ref()) else {
      return;
    };
    let pending = interp.pending_cancellation_timers();
    self.cancel_deadlines.retain(|(stage, inlet, _)| pending.contains(&(*stage, *inlet)));
    let now = clock.now_nanos();
    for (stage, inlet) in pending {
      let tracked = self.cancel_deadlines.iter().any(|(s, i, _)| (*s, *i) == (stage, inlet));
      if let Some(delay) = interp.cancellation_delay(stage).filter(|_| !tracked) {
        self.cancel_deadlines.push((stage, inlet, now.wrapping_add(SharedClock::nanos_of(delay))));
      }
    }
  }

  pub(crate) fn is_interpreter_done(&self) -> bool {
    self.interpreter.as_ref().is_some_and(|i| i.is_completed() || i.is_finished())
  }

  pub(crate) fn has_pending_work(&self) -> bool {
    self.interpreter.as_ref().is_some_and(|i| i.is_suspended() || !i.async_inputs().is_empty())
  }

  /// Arms the wake for the next deadline `delay` away through `schedule`, returning its handle.
  /// A delay beyond the scheduler's limit is armed at the longest delay it accepts (halving),
  /// so the wake fires early, finds nothing due and arms again until the deadline arrives.
  pub(crate) fn arm_wake<T>(
    delay: Duration,
    mut schedule: impl FnMut(Duration) -> Result<T, ScheduleError>,
  ) -> Option<T> {
    let mut delay = delay;
    loop {
      match schedule(delay) {
        | Ok(armed) => return Some(armed),
        | Err(ScheduleError::DelayTooLong(_)) if delay > Duration::from_nanos(1) => delay /= 2,
        | Err(_) => return None,
      }
    }
  }

  pub(crate) fn next_timer_deadline(&self) -> Option<(i64, i64)> {
    let now = self.clock.as_ref()?.now_nanos();
    let timer = self.timers.as_ref().and_then(StageTimerRegistry::next_deadline);
    let cancellations = self.cancel_deadlines.iter().map(|(_, _, deadline)| *deadline);
    timer.into_iter().chain(cancellations).min_by_key(|deadline| deadline.wrapping_sub(now)).map(|d| (now, d))
  }
}
