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
use core::{fmt, mem};

use fraktor_stream_domain::{async_time::TimerCadence, interpreter::ShellEventBudget};

use super::{TimerTask, TimerTasks};
use crate::kernel::{
  async_time::StageTimerRegistry,
  error::StreamError,
  interpreter::GraphInterpreter,
  materializer::{InterpreterSnapshot, LogicSnapshot, SubFusingActorMaterializer},
  shape::InletId,
  stage::{AsyncInput, AsyncInputHost, StageContext},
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
  /// The scheduler, once an actor hosts this shell.
  tasks: Option<TimerTasks>,
  /// The tasks of the `AfterDelay` cancellations that wait for their delay.
  cancellations: Vec<(usize, InletId, TimerTask)>,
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
      tasks: None,
      cancellations: Vec::new(),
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

  /// Attaches the [`StageTimerRegistry`] of the stages. The actor that hosts this shell binds it to the
  /// scheduler of its system.
  #[must_use]
  pub fn with_timers(mut self, timers: StageTimerRegistry) -> Self {
    self.timers = Some(timers);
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
    self.cancel_tasks();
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
      self.cancel_tasks();
    }
  }

  /// Cancels every timer and every delayed cancellation, once all stages have stopped. A cancellation that panics
  /// keeps none of the others.
  fn cancel_tasks(&mut self) {
    for (_, _, task) in mem::take(&mut self.cancellations) {
      StreamError::run_cleanup(move || task);
    }
    let host = self.tasks.take();
    StreamError::run_cleanup(move || host);
    if let Some(timers) = self.timers.as_ref() {
      timers.clear_all();
    }
  }

  /// Binds the async inputs to `host`, and the timers and the delayed cancellations to `tasks`.
  pub(crate) fn bind(&mut self, host: &AsyncInputHost, tasks: TimerTasks) {
    if let Some(interpreter) = self.interpreter.as_ref() {
      interpreter.bind_async_host(host);
    }
    if let Some(timers) = self.timers.as_ref() {
      timers.bind(tasks.clone());
    }
    self.tasks = Some(tasks);
  }

  pub(crate) fn clear_async_host(&self) {
    if let Some(interpreter) = self.interpreter.as_ref() {
      interpreter.clear_async_host();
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
    self.schedule_cancellations();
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

  /// Runs pending events within the two-tier `min(actor_limit, shell_event_limit)` budget, behind the
  /// start batch (`runBatch`, `ActorGraphInterpreter.scala:834-845`).
  ///
  /// Returns `(spent, needs_resume)`.
  pub(crate) fn drive_step(&mut self, actor_limit: usize) -> (usize, bool) {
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
    self.start_batch_pending = false;
    let start = interp.executed_events();
    interp.execute(budget);
    interp.flush_outputs();
    let spent = interp.executed_events().wrapping_sub(start).min(actor_limit);
    self.schedule_cancellations();
    let needs_resume = self.finish_batch_resume();
    (spent, needs_resume)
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

  /// Registers a task of its own for every new `AfterDelay` cancellation, whose run is an async callback of
  /// the stage (`GraphStage.scala:775-789`), and drops the ones whose inlet was cancelled or terminated.
  /// Without an actor the owner of the interpreter fires them.
  fn schedule_cancellations(&mut self) {
    let (Some(interp), Some(tasks)) = (self.interpreter.as_mut(), self.tasks.as_ref()) else {
      return;
    };
    let pending = interp.pending_cancellation_timers();
    self.cancellations.retain(|(stage, inlet, _)| pending.contains(&(*stage, *inlet)));
    for (stage, inlet) in pending {
      let scheduled = self.cancellations.iter().any(|(s, i, _)| (*s, *i) == (stage, inlet));
      let Some(delay) = interp.cancellation_delay(stage).filter(|_| !scheduled) else {
        continue;
      };
      let cancel = move |cx: &mut StageContext<'_>| {
        cx.fire_deferred_cancellation(inlet);
        Ok(())
      };
      match tasks.schedule(stage, delay, TimerCadence::Once, cancel) {
        | Ok(task) => self.cancellations.push((stage, inlet, task)),
        | Err(error) => interp.invoke_stage_callback(stage, |_| Err(StreamError::from_error(error))),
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
}
