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

use alloc::{borrow::Cow, string::String, vec::Vec};
use core::{fmt, mem, time::Duration};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_stream_kernel_domain::interpreter::ShellEventBudget;

use crate::{
  async_time::{SharedClock, StageTimerRegistry},
  kernel::{
    error::StreamError,
    interpreter::GraphInterpreter,
    materializer::{InterpreterSnapshot, LogicSnapshot, SubFusingActorMaterializer},
    shape::InletId,
    stage::{AsyncInput, AsyncInputHost},
    sync::Arc,
  },
};

#[cfg(test)]
#[path = "graph_interpreter_shell_test.rs"]
mod tests;

const DEFAULT_INPUT_BUFFER_MAX: u32 = 16;

/// Represents a single fused graph interpreter shell hosted inside an island actor.
pub struct GraphInterpreterShell {
  id: u64,
  name: Cow<'static, str>,
  initialized: bool,
  start_batch_pending: bool,
  completed: bool,
  aborted_with: Option<StreamError>,
  post_stop_invoked: bool,
  shell_event_limit: u32,
  resume_scheduled: bool,
  interpreter: Option<GraphInterpreter>,
  timers: Option<StageTimerRegistry>,
  clock: Option<SharedClock>,
  cancel_deadlines: Vec<(usize, InletId, i64)>,
}

impl fmt::Debug for GraphInterpreterShell {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("GraphInterpreterShell")
      .field("id", &self.id)
      .field("name", &self.name)
      .field("shell_event_limit", &self.shell_event_limit)
      .finish_non_exhaustive()
  }
}

impl GraphInterpreterShell {
  /// Creates a new uninitialized shell with `id` and `name`.
  #[must_use]
  pub fn new(id: u64, name: impl Into<String>) -> Self {
    Self::named(id, Cow::Owned(name.into()))
  }

  const fn named(id: u64, name: Cow<'static, str>) -> Self {
    Self {
      id,
      name,
      initialized: false,
      start_batch_pending: false,
      completed: false,
      aborted_with: None,
      post_stop_invoked: false,
      shell_event_limit: ShellEventBudget::shell_event_limit(DEFAULT_INPUT_BUFFER_MAX),
      resume_scheduled: false,
      interpreter: None,
      timers: None,
      clock: None,
      cancel_deadlines: Vec::new(),
    }
  }

  /// Creates a new uninitialized shell hosting a live [`GraphInterpreter`].
  #[must_use]
  pub fn with_interpreter(id: u64, name: impl Into<String>, interpreter: GraphInterpreter) -> Self {
    Self::with_interpreter_cow(id, Cow::Owned(name.into()), interpreter)
  }

  /// Creates a new uninitialized shell hosting `interpreter`, without copying a constant `name`.
  pub(crate) fn with_interpreter_cow(id: u64, name: Cow<'static, str>, interpreter: GraphInterpreter) -> Self {
    Self { interpreter: Some(interpreter), ..Self::named(id, name) }
  }

  /// Configures `shellEventLimit = max(1, input_buffer_max) * 16`
  /// (`ActorGraphInterpreter.scala:718-722`).
  #[must_use]
  pub const fn with_input_buffer_max(mut self, input_buffer_max: u32) -> Self {
    self.shell_event_limit = ShellEventBudget::shell_event_limit(input_buffer_max);
    self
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

  /// Returns the per-shell event limit (`InputBuffer.max * 16`, `ActorGraphInterpreter.scala:718`).
  #[must_use]
  pub const fn shell_event_limit(&self) -> u32 {
    self.shell_event_limit
  }

  /// Returns whether this shell hosts a live [`GraphInterpreter`].
  #[must_use]
  pub const fn has_interpreter(&self) -> bool {
    self.interpreter.is_some()
  }

  /// Returns whether this shell has a [`StageTimerRegistry`], which needs a timer waker.
  pub(crate) const fn has_timers(&self) -> bool {
    self.timers.is_some()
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

  /// Attaches the hosting actor's [`SubFusingActorMaterializer`] before [`init`](Self::init).
  pub(crate) fn set_sub_fusing_materializer(&mut self, materializer: SubFusingActorMaterializer) {
    if let Some(interpreter) = self.interpreter.as_mut() {
      interpreter.set_sub_fusing_materializer(materializer);
    }
  }

  /// Initializes this shell and its hosted [`GraphInterpreter`], if any. The next batch with a
  /// budget runs the events that the stages queued in `preStart` before any other input
  /// (`ActorGraphInterpreter.scala:782-783`).
  pub fn init(&mut self) {
    if self.initialized {
      return;
    }
    self.initialized = true;
    if let Some(interpreter) = self.interpreter.as_mut() {
      interpreter.init();
      self.start_batch_pending = true;
      interpreter.flush_outputs();
    }
  }

  /// Marks this shell as completed normally and invokes its `post_stop` cleanup.
  pub fn complete(&mut self) {
    self.completed = true;
    self.post_stop_invoked = true;
    self.resume_scheduled = false;
    if let Some(interpreter) = self.interpreter.as_mut() {
      interpreter.flush_outputs();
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
      self.resume_scheduled = false;
      if let Some(interpreter) = self.interpreter.as_mut() {
        interpreter.try_abort(error);
      }
      if let Some(timers) = self.timers.as_ref() {
        timers.clear_all();
      }
    }
  }

  /// Binds the async inputs to `host` and, when this shell [has timers](Self::has_timers), its timers
  /// to `timer_waker`.
  pub(crate) fn bind_wakers(&self, host: &AsyncInputHost, timer_waker: Option<Arc<dyn Fn() + Send + Sync>>) {
    if let Some(interpreter) = self.interpreter.as_ref() {
      interpreter.bind_async_host(host);
    }
    if let (Some(timers), Some(timer_waker)) = (self.timers.as_ref(), timer_waker) {
      timers.set_waker(timer_waker);
    }
  }

  pub(crate) fn clear_wakers(&self) {
    if let Some(interpreter) = self.interpreter.as_ref() {
      interpreter.clear_async_host();
    }
    if let Some(timers) = self.timers.as_ref() {
      timers.clear_waker();
    }
  }

  /// Runs one `BoundaryEvent` of this shell with up to `actor_limit` units of work (`processEvent`,
  /// `ActorGraphInterpreter.scala:786-789`). A boundary signal is free (`:70-79`). An async input
  /// costs one of the actor's limit, also when its stage has stopped, and the events behind it run
  /// within `min(actor_limit - 1, shell_event_limit)` (`:624-650,810-856`). The event itself always
  /// runs, so it is not lost when the start batch spent the limit.
  ///
  /// Returns `(spent, needs_resume)`.
  pub(crate) fn process_event(&mut self, input: AsyncInput, actor_limit: usize) -> (usize, bool) {
    let started = self.run_start_batch(actor_limit);
    self.resume_scheduled = false;
    let own = usize::from(!matches!(input, AsyncInput::Boundary { .. }));
    let budget = self.batch_budget(actor_limit.saturating_sub(started + own));
    let Some(interp) = self.interpreter.as_mut() else {
      return (0, false);
    };
    let start = interp.executed_events();
    let further = interp.run_async_input(input, budget).saturating_sub(1);
    let spent = further + interp.executed_events().wrapping_sub(start);
    interp.execute(budget.saturating_sub(spent));
    interp.flush_outputs();
    let spent = further + interp.executed_events().wrapping_sub(start);
    self.track_cancellation_deadlines();
    let needs_resume = self.finish_batch_resume();
    ((started + own + spent).min(actor_limit), needs_resume)
  }

  /// Runs the batch that [`init`](Self::init) left to its caller, once, and returns the events it
  /// spent of `actor_limit` (`ActorGraphInterpreter.scala:782-783`).
  fn run_start_batch(&mut self, actor_limit: usize) -> usize {
    if actor_limit == 0 || !mem::take(&mut self.start_batch_pending) {
      return 0;
    }
    let budget = self.batch_budget(actor_limit);
    self.interpreter.as_mut().map_or(0, |interp| interp.execute(budget))
  }

  fn batch_budget(&self, actor_limit: usize) -> usize {
    let actor_limit = u32::try_from(actor_limit).unwrap_or(u32::MAX);
    ShellEventBudget::interpreter_limit(actor_limit, self.shell_event_limit) as usize
  }

  /// Runs due timers and pending events within the two-tier `min(actor_limit, shell_event_limit)`
  /// budget, behind the start batch.
  ///
  /// Returns `(spent, needs_resume)`.
  pub(crate) fn drive_step(&mut self, actor_limit: usize, fire_timers: bool) -> (usize, bool) {
    if actor_limit == 0 {
      return (0, self.finish_batch_resume());
    }
    self.resume_scheduled = false;
    let budget = self.batch_budget(actor_limit);
    let Some(interp) = self.interpreter.as_mut() else {
      return (0, false);
    };
    if budget == 0 {
      return (0, false);
    }
    let start = interp.executed_events();
    if mem::take(&mut self.start_batch_pending) {
      interp.execute(budget);
    }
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
    let rem = budget.saturating_sub(spent(interp, handlers));
    if rem > 0 {
      interp.execute(rem);
    }
    interp.flush_outputs();
    let total_spent = spent(interp, handlers).min(actor_limit);
    self.track_cancellation_deadlines();
    let needs_resume = self.finish_batch_resume();
    (total_spent, needs_resume)
  }

  /// Returns whether the caller must queue a `ResumeShell` for this shell: it has work left and
  /// none is queued yet. It waits behind the other shells' work, so a busy shell cannot starve them (`finishBatch`, `ActorGraphInterpreter.scala:847-862`).
  fn finish_batch_resume(&mut self) -> bool {
    if self.is_interpreter_done() || !self.has_pending_work() || self.resume_scheduled {
      return false;
    }
    self.resume_scheduled = true;
    true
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

  /// Captures the logics and connections of this shell as they are now
  /// (`toSnapshot`, `ActorGraphInterpreter.scala:931-938`).
  pub(crate) fn to_snapshot(&self) -> InterpreterSnapshot {
    let (logics, connections) = self.interpreter.as_ref().map_or_else(Default::default, |interpreter| {
      let snapshot = interpreter.to_snapshot();
      let logics: Vec<LogicSnapshot> = snapshot
        .stage_labels
        .into_iter()
        .enumerate()
        .map(|(index, label)| LogicSnapshot::new(index, label, interpreter.stage(index).is_finalized()))
        .collect();
      (logics, snapshot.connections.into_iter().map(|(_, _, state)| state).collect())
    });
    if !self.initialized {
      return InterpreterSnapshot::Uninitialized { logics };
    }
    let stopped_logics = logics.iter().filter(|logic| logic.is_stopped()).cloned().collect();
    InterpreterSnapshot::Running { logics, connections, stopped_logics }
  }

  /// Returns whether a `ResumeShell` of this shell waits, in the short-circuit buffer or in the
  /// mailbox of the actor (`resumeScheduled`, `ActorGraphInterpreter.scala:804-808`).
  pub(crate) const fn is_resume_scheduled(&self) -> bool {
    self.resume_scheduled
  }

  pub(crate) fn is_interpreter_done(&self) -> bool {
    self.interpreter.as_ref().is_some_and(|i| i.is_completed() || i.is_finished())
  }

  pub(crate) fn has_pending_work(&self) -> bool {
    self.interpreter.as_ref().is_some_and(GraphInterpreter::is_suspended)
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

  /// Returns whether a stage timer or a cancellation deadline of this shell has passed.
  pub(crate) fn has_due_timer(&self) -> bool {
    self.next_timer_deadline().is_some_and(|(now, deadline)| deadline.wrapping_sub(now) <= 0)
  }

  pub(crate) fn next_timer_deadline(&self) -> Option<(i64, i64)> {
    let now = self.clock.as_ref()?.now_nanos();
    let timer = self.timers.as_ref().and_then(StageTimerRegistry::next_deadline);
    let cancellations = self.cancel_deadlines.iter().map(|(_, _, deadline)| *deadline);
    timer.into_iter().chain(cancellations).min_by_key(|deadline| deadline.wrapping_sub(now)).map(|d| (now, d))
  }
}
