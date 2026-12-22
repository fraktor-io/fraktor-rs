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

//! Island actor host managing fused shells, `SyncProcessingLimit`, short-circuit queue,
//! boundary batching, and abrupt `postStop` (`ActorGraphInterpreter.scala:944-1082`).

use alloc::{boxed::Box, collections::VecDeque, string::String, vec, vec::Vec};
use core::{fmt, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{scheduler::Cancellable, supervision::ActorError, Actor, ActorContext},
  message::Message,
};
use fraktor_stream_kernel_domain::interpreter::DriverResumeDecision;
use portable_atomic::{AtomicBool, Ordering};

use super::{ActorGraphInterpreterCommand, GraphInterpreterShell};
use crate::kernel::{
  error::{AbruptTerminationError, StreamError},
  sync::Arc,
};

type StopCleanup = Box<dyn FnOnce() + Send>;

/// Island actor state machine coordinating initial and subfused [`GraphInterpreterShell`]s.
pub struct ActorGraphInterpreter {
  dispatcher: String,
  sync_processing_limit: u32,
  current_limit: u32,
  active_shells: Vec<GraphInterpreterShell>,
  new_shells: Vec<GraphInterpreterShell>,
  short_circuit_queue: VecDeque<u64>,
  resume_pending: bool,
  resume_fire_timers: bool,
  actor_stopped: bool,
  abrupt_stop: bool,
  aborted_shells: usize,
  batch_buffered: VecDeque<u64>,
  batch_demand: usize,
  batch_failed: bool,
  delivered_from_batch: Vec<u64>,
  scheduled_timer: Option<(i64, Arc<dyn Cancellable>)>,
  timer_wake_scheduled: Arc<AtomicBool>,
  on_stop_cleanup: Option<StopCleanup>,
}

impl fmt::Debug for ActorGraphInterpreter {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ActorGraphInterpreter")
      .field("dispatcher", &self.dispatcher)
      .field("active_shells", &self.active_shells.len())
      .field("actor_stopped", &self.actor_stopped)
      .finish_non_exhaustive()
  }
}

impl ActorGraphInterpreter {
  /// Starts an island actor on `dispatcher` with `sync_processing_limit` (clamped to `>= 1` so
  /// the actor can always make progress on `Resume`) and an initial shell.
  #[must_use]
  pub fn new(
    dispatcher: impl Into<String>,
    sync_processing_limit: u32,
    mut initial_shell: GraphInterpreterShell,
  ) -> Self {
    initial_shell.init();
    let effective_limit = sync_processing_limit.max(1);
    Self {
      dispatcher: dispatcher.into(),
      sync_processing_limit: effective_limit,
      current_limit: effective_limit,
      active_shells: vec![initial_shell],
      new_shells: Vec::new(),
      short_circuit_queue: VecDeque::new(),
      resume_pending: false,
      resume_fire_timers: true,
      actor_stopped: false,
      abrupt_stop: false,
      aborted_shells: 0,
      batch_buffered: VecDeque::new(),
      batch_demand: 0,
      batch_failed: false,
      delivered_from_batch: Vec::new(),
      scheduled_timer: None,
      timer_wake_scheduled: Arc::new(AtomicBool::new(false)),
      on_stop_cleanup: None,
    }
  }

  /// Registers a one-shot cleanup hook invoked when this island actor finishes `post_stop`.
  pub(crate) fn with_on_stop_cleanup(mut self, cleanup: StopCleanup) -> Self {
    self.on_stop_cleanup = Some(cleanup);
    self
  }

  /// Returns the dispatcher assigned to this island actor.
  #[must_use]
  pub fn dispatcher(&self) -> &str {
    &self.dispatcher
  }

  /// Returns the count of currently active shells.
  #[must_use]
  pub fn active_shell_count(&self) -> usize {
    self.active_shells.len()
  }

  /// Returns the count of newly registered (uninitialized) subfused shells.
  #[must_use]
  pub fn new_shell_count(&self) -> usize {
    self.new_shells.len()
  }

  /// Returns remaining `SyncProcessingLimit` in the current turn.
  #[must_use]
  pub const fn current_limit(&self) -> u32 {
    self.current_limit
  }

  /// Returns the number of events queued in `shortCircuitBuffer`.
  #[must_use]
  pub fn short_circuit_len(&self) -> usize {
    self.short_circuit_queue.len()
  }

  /// Returns whether a `Resume` message has been scheduled to yield the actor turn.
  #[must_use]
  pub const fn is_resume_pending(&self) -> bool {
    self.resume_pending
  }

  /// Returns whether this island actor has stopped.
  #[must_use]
  pub const fn is_stopped(&self) -> bool {
    self.actor_stopped
  }

  /// Returns whether the actor stopped abruptly via `post_stop` with live shells.
  #[must_use]
  pub const fn is_abrupt_stop(&self) -> bool {
    self.abrupt_stop
  }

  /// Returns how many shells were aborted during `post_stop`.
  #[must_use]
  pub const fn aborted_shell_count(&self) -> usize {
    self.aborted_shells
  }

  /// Registers a subfused shell before initialization (`ActorGraphInterpreter.scala:980-984`).
  pub fn register_shell(&mut self, shell: GraphInterpreterShell) {
    if !self.actor_stopped {
      self.new_shells.push(shell);
    }
  }

  /// Moves the oldest shell from `new_shells` into `active_shells` and initializes it
  /// (`ActorGraphInterpreter.scala:990-1001`).
  pub fn finish_shell_registration(&mut self) -> bool {
    if self.actor_stopped || self.new_shells.is_empty() {
      return false;
    }
    let mut shell = self.new_shells.remove(0);
    shell.init();
    self.active_shells.push(shell);
    true
  }

  /// Marks an active shell as completed. The actor stops only when both `active_shells`
  /// and `new_shells` are empty (`ActorGraphInterpreter.scala:1036-1039`).
  pub fn complete_shell(&mut self, shell_id: u64) -> bool {
    let Some(pos) = self.active_shells.iter().position(|s| s.id() == shell_id) else {
      return false;
    };
    let mut shell = self.active_shells.remove(pos);
    shell.complete();
    if self.active_shells.is_empty() && self.new_shells.is_empty() {
      self.actor_stopped = true;
    }
    true
  }

  /// Completes the oldest active shell (convenience for FIFO shell completion).
  pub fn complete_oldest_shell(&mut self) -> bool {
    if self.active_shells.is_empty() {
      return false;
    }
    let id = self.active_shells[0].id();
    self.complete_shell(id)
  }

  /// Enqueues an event onto the short-circuit queue and drains up to `current_limit`.
  /// When `current_limit` hits 0 with remaining events, sets `resume_pending = true`
  /// (`ActorGraphInterpreter.scala:975-978,1012-1025`).
  pub fn enqueue_short_circuit(&mut self, event_id: u64) {
    if self.actor_stopped {
      return;
    }
    self.short_circuit_queue.push_back(event_id);
    self.drain_short_circuit_step();
  }

  /// Processes one event from `short_circuit_queue` while `current_limit > 0`.
  pub fn drain_short_circuit_step(&mut self) -> bool {
    if self.actor_stopped || self.short_circuit_queue.is_empty() {
      return false;
    }
    if self.current_limit == 0 {
      self.resume_pending = true;
      return false;
    }
    self.short_circuit_queue.pop_front();
    self.current_limit -= 1;
    if self.current_limit == 0 && !self.short_circuit_queue.is_empty() {
      self.resume_pending = true;
    }
    true
  }

  /// Handles `Resume`, restoring `current_limit` to `sync_processing_limit`, clearing
  /// `resume_pending`, and draining queued short-circuit events up to `sync_processing_limit`
  /// (re-arming `resume_pending` if queued events still remain when the budget reaches zero;
  /// `ActorGraphInterpreter.scala:1052-1054`).
  pub fn handle_resume(&mut self) {
    if self.actor_stopped {
      return;
    }
    self.resume_pending = false;
    self.current_limit = self.sync_processing_limit;
    while self.drain_short_circuit_step() {}
  }

  /// Receives a boundary `OnNextBatch` with downstream demand
  /// (`ActorGraphInterpreter.scala:125-137,251-284`).
  pub fn receive_batch(&mut self, elements: Vec<u64>, demand: usize) {
    if self.actor_stopped || self.batch_failed {
      return;
    }
    for elem in elements {
      self.batch_buffered.push_back(elem);
    }
    self.batch_demand = self.batch_demand.saturating_add(demand);
  }

  /// Delivers one element from the buffered boundary batch if demand > 0 and not failed.
  pub fn deliver_from_batch(&mut self) -> Option<u64> {
    if self.actor_stopped || self.batch_failed || self.batch_demand == 0 {
      return None;
    }
    let elem = self.batch_buffered.pop_front()?;
    self.batch_demand -= 1;
    self.delivered_from_batch.push(elem);
    Some(elem)
  }

  /// Fails the boundary batch, preventing any subsequent delivery.
  pub fn fail_batch_boundary(&mut self) {
    self.batch_failed = true;
    self.batch_buffered.clear();
  }

  /// Returns how many elements remain buffered in the boundary batch.
  #[must_use]
  pub fn batch_buffered_len(&self) -> usize {
    self.batch_buffered.len()
  }

  /// Returns remaining boundary batch demand.
  #[must_use]
  pub const fn batch_demand(&self) -> usize {
    self.batch_demand
  }

  /// Returns whether the boundary batch has failed.
  #[must_use]
  pub const fn is_batch_failed(&self) -> bool {
    self.batch_failed
  }

  /// Returns elements delivered from the boundary batch in order.
  #[must_use]
  pub fn delivered_from_batch(&self) -> &[u64] {
    &self.delivered_from_batch
  }

  /// Abruptly stops the island actor (`ActorGraphInterpreter.postStop`, `:1063-1081`),
  /// aborting all remaining `active_shells` and `new_shells` with [`AbruptTerminationError`].
  pub fn post_stop(&mut self) -> Vec<GraphInterpreterShell> {
    self.cancel_scheduled_timer();
    let remaining = self.active_shells.len() + self.new_shells.len();
    self.actor_stopped = true;
    let mut aborted = Vec::with_capacity(remaining);
    if remaining > 0 {
      self.abrupt_stop = true;
      let err = StreamError::from_error(AbruptTerminationError::new(
        "ActorGraphInterpreter stopped abruptly while shells were still active",
      ));
      for mut shell in self.active_shells.drain(..) {
        shell.try_abort(err.clone());
        aborted.push(shell);
      }
      for mut shell in self.new_shells.drain(..) {
        shell.try_abort(err.clone());
        aborted.push(shell);
      }
      self.aborted_shells = aborted.len();
    }
    self.short_circuit_queue.clear();
    self.resume_pending = false;
    self.resume_fire_timers = true;
    aborted
  }

  /// Aborts the remaining shells and runs the stop cleanup, as the actor's `postStop` does; also
  /// used for an island actor that never started because spawning it failed.
  pub(crate) fn tear_down(&mut self) {
    for shell in self.active_shells.iter().chain(&self.new_shells) {
      shell.clear_wakers();
    }
    let aborted = ActorGraphInterpreter::post_stop(self);
    drop(aborted);
    if let Some(cleanup) = self.on_stop_cleanup.take() {
      cleanup();
    }
  }

  fn bind_shell_wakers(&self, context: &ActorContext<'_>) {
    let at = context.self_ref();
    let async_waker: Arc<dyn Fn() + Send + Sync> = Arc::from(Box::new(move || {
      at.tell(ActorGraphInterpreterCommand::AsyncInput, at.no_sender());
    }) as Box<dyn Fn() + Send + Sync>);
    let tt = context.self_ref();
    let tf = self.timer_wake_scheduled.clone();
    let timer_waker: Arc<dyn Fn() + Send + Sync> = Arc::from(Box::new(move || {
      if !tf.swap(true, Ordering::AcqRel) {
        tt.tell(ActorGraphInterpreterCommand::RescheduleTimers, tt.no_sender());
      }
    }) as Box<dyn Fn() + Send + Sync>);
    for shell in &self.active_shells {
      shell.bind_wakers(async_waker.clone(), timer_waker.clone());
    }
  }

  fn drive_active_shells(&mut self, mut fire_timers: bool) {
    if self.actor_stopped {
      return;
    }
    while self.current_limit > 0 {
      let mut progressed = false;
      for shell in &mut self.active_shells {
        if self.current_limit == 0 {
          break;
        }
        let spent = u32::try_from(shell.drive_step(self.current_limit as usize, fire_timers)).unwrap_or(u32::MAX);
        self.current_limit = self.current_limit.saturating_sub(spent);
        progressed |= spent > 0;
      }
      fire_timers = false;
      let done: Vec<u64> =
        self.active_shells.iter().filter(|s| s.is_interpreter_done()).map(GraphInterpreterShell::id).collect();
      for id in done {
        self.complete_shell(id);
      }
      if self.actor_stopped || !progressed {
        break;
      }
    }
    let has_pending_work =
      self.current_limit == 0 && self.active_shells.iter().any(GraphInterpreterShell::has_pending_work);
    self.resume_pending =
      DriverResumeDecision::evaluate(self.actor_stopped, self.current_limit, has_pending_work, self.resume_pending)
        .is_resume_pending();
  }

  fn finalize_turn(&mut self, context: &mut ActorContext<'_>, was_resume_pending: bool) {
    if self.actor_stopped {
      self.cancel_scheduled_timer();
      context.stop(&context.self_ref());
      return;
    }
    if self.resume_pending && !was_resume_pending {
      let self_ref = context.self_ref();
      self_ref.tell(ActorGraphInterpreterCommand::Resume, self_ref.no_sender());
    }
    self.sync_timers(context);
  }

  fn sync_timers(&mut self, context: &ActorContext<'_>) {
    let Some((now, deadline)) = self
      .active_shells
      .iter()
      .filter_map(GraphInterpreterShell::next_timer_deadline)
      .min_by_key(|(now, d)| d.wrapping_sub(*now))
    else {
      self.cancel_scheduled_timer();
      return;
    };
    let rem = deadline.wrapping_sub(now);
    if rem <= 0 {
      self.cancel_scheduled_timer();
      if !self.resume_pending {
        let self_ref = context.self_ref();
        self_ref.tell(ActorGraphInterpreterCommand::TimerTick, self_ref.no_sender());
      }
      return;
    }
    if self.scheduled_timer.as_ref().is_some_and(|(armed, _)| *armed == deadline) {
      return;
    }
    self.cancel_scheduled_timer();
    let (system, self_ref) = (context.system(), context.self_ref());
    let (scheduler, executor) = (system.scheduler(), system.default_task_executor());
    let armed = GraphInterpreterShell::arm_wake(Duration::from_nanos(rem as u64), |delay| {
      scheduler.schedule_once_message(
        delay,
        self_ref.clone(),
        Message::new(ActorGraphInterpreterCommand::TimerTick),
        self_ref.no_sender(),
        executor.clone(),
      )
    });
    if let Some(c) = armed {
      self.scheduled_timer = Some((deadline, c));
    }
  }

  fn cancel_scheduled_timer(&mut self) {
    if let Some((_, cancellable)) = self.scheduled_timer.take() {
      cancellable.cancel();
    }
  }
}

impl Actor for ActorGraphInterpreter {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.bind_shell_wakers(context);
    self.current_limit = self.sync_processing_limit;
    self.drive_active_shells(true);
    if self.resume_pending {
      self.resume_fire_timers = false;
    }
    // No `Resume` is in flight before the first turn, so a backlog queued before start needs one.
    self.finalize_turn(context, false);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(&command) = message.downcast_ref::<ActorGraphInterpreterCommand>() else {
      context.unhandled(message);
      return Ok(());
    };
    let was_resume_pending = self.resume_pending;
    match command {
      | ActorGraphInterpreterCommand::AsyncInput | ActorGraphInterpreterCommand::TimerTick => {
        let fire_timers = command == ActorGraphInterpreterCommand::TimerTick;
        if fire_timers {
          self.cancel_scheduled_timer();
        }
        if !self.resume_pending {
          self.current_limit = self.sync_processing_limit;
        }
        self.drive_active_shells(fire_timers);
        if self.resume_pending && !was_resume_pending {
          self.resume_fire_timers = !fire_timers;
        }
        self.finalize_turn(context, was_resume_pending);
      },
      | ActorGraphInterpreterCommand::RescheduleTimers => {
        self.timer_wake_scheduled.store(false, Ordering::Release);
        self.sync_timers(context);
      },
      | ActorGraphInterpreterCommand::Resume => {
        let fire_timers = self.resume_fire_timers;
        if fire_timers {
          // Due timers poll before the short-circuit backlog can spend the whole budget.
          self.resume_pending = false;
          self.current_limit = self.sync_processing_limit;
          self.drive_active_shells(true);
          while self.drain_short_circuit_step() {}
        } else {
          self.handle_resume();
          self.drive_active_shells(false);
        }
        self.resume_fire_timers = if self.resume_pending { !fire_timers } else { true };
        self.finalize_turn(context, false);
      },
      | ActorGraphInterpreterCommand::Shutdown => context.stop(&context.self_ref()),
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.tear_down();
    Ok(())
  }
}
