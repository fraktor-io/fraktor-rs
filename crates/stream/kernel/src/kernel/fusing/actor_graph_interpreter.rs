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

//! Island actor host managing fused shells, `SubFusingActorMaterializer`, `RegisterShell`,
//! `BoundaryEvent`, `shortCircuitBuffer`, two-tier `shellEventLimit` / `SyncProcessingLimit`,
//! and abrupt `postStop` (`ActorGraphInterpreter.scala:944-1082`).

use alloc::{
  borrow::Cow,
  boxed::Box,
  collections::VecDeque,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{fmt, mem, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, scheduler::Cancellable, supervision::ActorError, Actor, ActorContext},
  message::Message,
};
use fraktor_actor_port::execution_host;
use fraktor_stream_kernel_domain::interpreter::{DriverResumeDecision, ShellEventBudget};
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::{
  ActorGraphInterpreterCommand, BoundaryEnvelope, GraphInterpreterShell, ShortCircuitEvent, SnapshotRequest,
};
use crate::kernel::{
  boundary::SendBox,
  error::{AbruptTerminationError, StreamError},
  materializer::{StreamMaterializer, StreamSnapshot, SubFusingActorMaterializer},
  stage::{AsyncInput, AsyncInputHost},
  sync::{Arc, LockCell},
};

#[cfg(test)]
#[path = "actor_graph_interpreter_test.rs"]
mod tests;

type StopCleanup = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct ActorSharedState {
  host_actor: Option<ActorRef>,
  new_shells: Vec<GraphInterpreterShell>,
  /// Allocated by the first event, as an island without short-circuited input needs none
  /// (`ActorGraphInterpreter.scala:973-977`).
  short_circuit: Option<VecDeque<ShortCircuitEvent>>,
}

impl ActorSharedState {
  /// Queues `event` and returns how many events wait (`enqueueToShortCircuit`, `:975-978`).
  fn enqueue(&mut self, event: ShortCircuitEvent) -> usize {
    let buffer = self.short_circuit.get_or_insert_with(VecDeque::new);
    buffer.push_back(event);
    buffer.len()
  }
}

/// What an island actor shares with its [`SubFusingActorMaterializer`] and its async inputs.
///
/// Every value that leaves the state is moved out of the critical section and dropped after it.
pub(crate) struct ActorShared {
  /// The execution context that runs a turn of the actor, incremented by one, or 0 between turns.
  active_context_id: AtomicUsize,
  state: LockCell<ActorSharedState>,
}

impl ActorShared {
  fn new() -> Self {
    Self { active_context_id: AtomicUsize::new(0), state: LockCell::new(ActorSharedState::default()) }
  }

  /// Returns the island actor while it runs.
  pub(crate) fn host_actor(&self) -> Option<ActorRef> {
    self.state.with(|state| state.host_actor.clone())
  }

  fn set_host_actor(&self, host_actor: ActorRef) {
    let previous = self.state.with(|state| state.host_actor.replace(host_actor));
    drop(previous);
  }

  /// Queues `shell` and the `Resume` that starts it (`registerShell`, `:980-984`).
  fn register_shell(&self, shell: GraphInterpreterShell) {
    self.state.with(|state| {
      state.new_shells.push(shell);
      state.enqueue(ShortCircuitEvent::Resume);
    });
  }

  fn take_new_shells(&self) -> Vec<GraphInterpreterShell> {
    self.state.with(|state| mem::take(&mut state.new_shells))
  }

  fn new_shell_count(&self) -> usize {
    self.state.with(|state| state.new_shells.len())
  }

  fn enqueue(&self, event: ShortCircuitEvent) -> usize {
    self.state.with(|state| state.enqueue(event))
  }

  fn pop_event(&self) -> Option<ShortCircuitEvent> {
    self.state.with(|state| state.short_circuit.as_mut().and_then(VecDeque::pop_front))
  }

  fn event_count(&self) -> usize {
    self.state.with(|state| state.short_circuit.as_ref().map_or(0, VecDeque::len))
  }

  /// Removes the queued `ResumeShell` events of `shell_id`, which hold nothing but the identifier.
  fn remove_resume(&self, shell_id: u64) {
    self.state.with(|state| {
      if let Some(buffer) = state.short_circuit.as_mut() {
        buffer.retain(|event| !matches!(event, ShortCircuitEvent::ResumeShell(id) if *id == shell_id));
      }
    });
  }

  /// Forgets the actor and drops the shells and events that still wait.
  fn clear(&self) {
    let remaining = self.state.with(mem::take);
    drop(remaining);
  }

  fn is_same_actor_turn(&self) -> bool {
    let active = self.active_context_id.load(Ordering::Acquire);
    if active == 0 {
      return false;
    }
    execution_host().context_id().is_some_and(|id| id.wrapping_add(1) == active)
  }
}

struct ActiveTurnGuard(Arc<ActorShared>);

impl ActiveTurnGuard {
  fn enter(shared: &Arc<ActorShared>) -> Self {
    let encoded = execution_host().context_id().map_or(0, |id| id.wrapping_add(1));
    shared.active_context_id.store(encoded, Ordering::Release);
    Self(shared.clone())
  }
}

impl Drop for ActiveTurnGuard {
  fn drop(&mut self) {
    self.0.active_context_id.store(0, Ordering::Release);
  }
}

/// Island actor state machine coordinating initial and subfused [`GraphInterpreterShell`]s.
pub struct ActorGraphInterpreter {
  dispatcher: Cow<'static, str>,
  sync_processing_limit: u32,
  current_limit: u32,
  active_shells: Vec<GraphInterpreterShell>,
  new_shells: Vec<GraphInterpreterShell>,
  shared: Arc<ActorShared>,
  sub_fusing_materializer: Option<SubFusingActorMaterializer>,
  resume_pending: bool,
  resume_fire_timers: bool,
  actor_stopped: bool,
  abrupt_stop: bool,
  aborted_shells: usize,
  scheduled_timer: Option<(i64, Arc<dyn Cancellable>)>,
  /// Whether a `RescheduleTimers` is on its way. Allocated by the first shell with timers.
  timer_wake_scheduled: Option<Arc<AtomicBool>>,
  /// Whether a `TimerTick` for a deadline that has passed is on its way.
  timer_tick_sent: bool,
  on_stop_cleanup: Option<StopCleanup>,
}

impl fmt::Debug for ActorGraphInterpreter {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ActorGraphInterpreter")
      .field("dispatcher", &self.dispatcher)
      .field("active_shells", &self.active_shells.len())
      .field("new_shells", &self.new_shells.len())
      .field("actor_stopped", &self.actor_stopped)
      .finish_non_exhaustive()
  }
}

impl ActorGraphInterpreter {
  /// Starts an island actor on `dispatcher` with `sync_processing_limit` (clamped to `>= 1` so
  /// the actor can always make progress on `Resume`) and an initial shell, which `pre_start`
  /// initializes (`ActorGraphInterpreter.scala:1003-1010`).
  #[must_use]
  pub fn new(dispatcher: impl Into<String>, sync_processing_limit: u32, initial_shell: GraphInterpreterShell) -> Self {
    Self::build(Cow::Owned(dispatcher.into()), sync_processing_limit, initial_shell, None)
  }

  /// Starts an island actor on `dispatcher` with a delegate [`StreamMaterializer`] so its
  /// [`SubFusingActorMaterializer`] is attached to `initial_shell` before `init()` runs
  /// (`ActorGraphInterpreter.scala:950`).
  pub(crate) fn with_materializer_init(
    dispatcher: impl Into<Cow<'static, str>>,
    sync_processing_limit: u32,
    initial_shell: GraphInterpreterShell,
    materializer: StreamMaterializer,
  ) -> Self {
    Self::build(dispatcher.into(), sync_processing_limit, initial_shell, Some(materializer))
  }

  fn build(
    dispatcher: Cow<'static, str>,
    sync_processing_limit: u32,
    mut initial_shell: GraphInterpreterShell,
    delegate_materializer: Option<StreamMaterializer>,
  ) -> Self {
    let effective_limit = sync_processing_limit.max(1);
    let shared = Arc::new(ActorShared::new());
    let sub_fusing_materializer = delegate_materializer.map(|delegate| {
      let host = shared.clone();
      let fallback_ref = delegate.supervisor().map(|s| s.actor_ref().clone());
      SubFusingActorMaterializer::new(delegate, shared.clone(), move |shell| match host.host_actor() {
        | Some(self_ref) if !host.is_same_actor_turn() => {
          let command = ActorGraphInterpreterCommand::RegisterShell(SendBox::new(Box::new(shell)));
          self_ref.tell(command, self_ref.no_sender());
          self_ref
        },
        | self_ref => {
          host.register_shell(shell);
          self_ref.or_else(|| fallback_ref.clone()).expect("materializer has supervisor")
        },
      })
    });
    if let Some(sub_mat) = sub_fusing_materializer.clone() {
      initial_shell.set_sub_fusing_materializer(sub_mat);
    }
    Self {
      dispatcher,
      sync_processing_limit: effective_limit,
      current_limit: effective_limit,
      active_shells: vec![initial_shell],
      new_shells: Vec::new(),
      shared,
      sub_fusing_materializer,
      resume_pending: false,
      resume_fire_timers: true,
      actor_stopped: false,
      abrupt_stop: false,
      aborted_shells: 0,
      scheduled_timer: None,
      timer_wake_scheduled: None,
      timer_tick_sent: false,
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
    self.new_shells.len() + self.shared.new_shell_count()
  }

  /// Returns remaining `SyncProcessingLimit` in the current turn.
  #[must_use]
  pub const fn current_limit(&self) -> u32 {
    self.current_limit
  }

  /// Returns the number of events queued in `shortCircuitBuffer`.
  #[must_use]
  pub fn short_circuit_len(&self) -> usize {
    self.shared.event_count()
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

  /// Registers a subfused shell before initialization (`ActorGraphInterpreter.scala:980-984`). It is
  /// newer than every shell that already waits, also than those the actor has not taken over yet.
  pub fn register_shell(&mut self, shell: GraphInterpreterShell) {
    if !self.actor_stopped {
      self.absorb_shared_new_shells();
      self.new_shells.push(shell);
      let queued = self.shared.enqueue(ShortCircuitEvent::Resume);
      if queued > self.sync_processing_limit as usize {
        self.resume_pending = true;
      }
    }
  }

  /// Moves the newest shell from `new_shells` into `active_shells` and initializes it: Pekko
  /// prepends a registered shell and starts the head (`ActorGraphInterpreter.scala:980-1001`).
  pub fn finish_shell_registration(&mut self) -> bool {
    self.absorb_shared_new_shells();
    if self.actor_stopped {
      return false;
    }
    let Some(mut shell) = self.new_shells.pop() else {
      return false;
    };
    if !shell.is_initialized() {
      shell.init();
    }
    self.active_shells.push(shell);
    true
  }

  /// Marks an active shell as completed. The actor stops only when both `active_shells`
  /// and `new_shells` are empty (`ActorGraphInterpreter.scala:1036-1039`).
  pub fn complete_shell(&mut self, shell_id: u64) -> bool {
    self.absorb_shared_new_shells();
    let Some(pos) = self.active_shells.iter().position(|s| s.id() == shell_id) else {
      return false;
    };
    let mut shell = self.active_shells.remove(pos);
    shell.clear_wakers();
    shell.complete();
    self.absorb_shared_new_shells();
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

  /// Abruptly stops the island actor (`ActorGraphInterpreter.postStop`, `:1063-1081`),
  /// aborting all remaining `active_shells` and `new_shells` with [`AbruptTerminationError`]. A
  /// shell that never started is started first, the newest one first, and is aborted only if it is
  /// still running then.
  pub fn post_stop(&mut self) -> Vec<GraphInterpreterShell> {
    self.cancel_scheduled_timer();
    self.absorb_shared_new_shells();
    let materializer = self.sub_fusing_materializer.take();
    let remaining = self.active_shells.len() + self.new_shells.len();
    self.actor_stopped = true;
    let mut aborted = Vec::with_capacity(remaining);
    if remaining > 0 {
      self.abrupt_stop = true;
      let err = StreamError::from_error(AbruptTerminationError::new(
        "ActorGraphInterpreter stopped abruptly while shells were still active",
      ));
      for mut shell in self.active_shells.drain(..) {
        shell.init();
        shell.clear_wakers();
        shell.try_abort(err.clone());
        aborted.push(shell);
      }
      // What an active shell registered as it stopped starts too (`:1076-1079`).
      self.absorb_shared_new_shells();
      while let Some(mut shell) = self.new_shells.pop() {
        if let Some(materializer) = &materializer {
          shell.set_sub_fusing_materializer(materializer.clone());
        }
        shell.init();
        let (spent, _) = shell.drive_step(self.current_limit as usize, false);
        self.current_limit = self.current_limit.saturating_sub(u32::try_from(spent).unwrap_or(u32::MAX));
        shell.clear_wakers();
        if shell.is_interpreter_done() {
          shell.complete();
        } else {
          shell.try_abort(err.clone());
          aborted.push(shell);
        }
      }
      self.aborted_shells = aborted.len();
    }
    // What a shell registered while it was started here never starts.
    self.shared.clear();
    self.resume_pending = false;
    self.resume_fire_timers = true;
    aborted
  }

  /// Aborts the remaining shells and runs the stop cleanup, as the actor's `postStop` does; also
  /// used for an island actor that never started because spawning it failed.
  pub(crate) fn tear_down(&mut self) {
    self.absorb_shared_new_shells();
    for shell in self.active_shells.iter().chain(&self.new_shells) {
      shell.clear_wakers();
    }
    let aborted = ActorGraphInterpreter::post_stop(self);
    drop(aborted);
    if let Some(cleanup) = self.on_stop_cleanup.take() {
      cleanup();
    }
  }

  fn absorb_shared_new_shells(&mut self) {
    self.new_shells.extend(self.shared.take_new_shells());
  }

  /// Captures every shell of this island, the newest unstarted one first
  /// (`ActorGraphInterpreter.scala:980-984,1056-1061`).
  fn to_snapshot(&self, path: String) -> StreamSnapshot {
    let active = self.active_shells.iter().map(GraphInterpreterShell::to_snapshot).collect();
    let new = self.new_shells.iter().rev().map(GraphInterpreterShell::to_snapshot).collect();
    StreamSnapshot::new(path, active, new)
  }

  fn init_sub_fusing_materializer(&mut self, context: &ActorContext<'_>) {
    self.shared.set_host_actor(context.self_ref());
  }

  fn bind_shell(&mut self, shell: &mut GraphInterpreterShell, context: &ActorContext<'_>) {
    if let Some(sub_mat) = self.sub_fusing_materializer.clone() {
      shell.set_sub_fusing_materializer(sub_mat);
    }
    let shell_id = shell.id();
    let to_actor = context.self_ref();
    let shared = self.shared.clone();
    let host: AsyncInputHost = Arc::from(Box::new(move |input| {
      let envelope = BoundaryEnvelope::new(shell_id, input);
      if shared.is_same_actor_turn() {
        shared.enqueue(ShortCircuitEvent::Boundary(envelope));
      } else {
        to_actor.tell(ActorGraphInterpreterCommand::BoundaryEvent(SendBox::new(envelope)), to_actor.no_sender());
      }
    }) as Box<dyn Fn(AsyncInput) + Send + Sync>);

    let timer_waker = shell.has_timers().then(|| self.timer_waker(context));
    shell.bind_wakers(&host, timer_waker);
  }

  /// Creates the waker of a shell with timers. All of them share one flag, so that one
  /// `RescheduleTimers` at a time is on its way.
  fn timer_waker(&mut self, context: &ActorContext<'_>) -> Arc<dyn Fn() + Send + Sync> {
    let to_actor = context.self_ref();
    let scheduled = self.timer_wake_scheduled.get_or_insert_with(|| Arc::new(AtomicBool::new(false))).clone();
    Arc::from(Box::new(move || {
      if !scheduled.swap(true, Ordering::AcqRel) {
        to_actor.tell(ActorGraphInterpreterCommand::RescheduleTimers, to_actor.no_sender());
      }
    }) as Box<dyn Fn() + Send + Sync>)
  }

  fn finish_shell_registration_in_actor(&mut self, context: &ActorContext<'_>) {
    self.absorb_shared_new_shells();
    while let Some(mut shell) = self.new_shells.pop() {
      if shell.is_initialized() {
        self.active_shells.push(shell);
        continue;
      }
      self.bind_shell(&mut shell, context);
      shell.init();
      let shell_id = shell.id();
      let (spent, needs_resume) = shell.drive_step(self.current_limit as usize, false);
      let spent_u32 = u32::try_from(spent).unwrap_or(u32::MAX);
      self.current_limit = self.current_limit.saturating_sub(spent_u32);
      if !shell.has_interpreter() || shell.is_interpreter_done() {
        shell.clear_wakers();
        shell.complete();
        // The shell may have registered shells of its own before it ended: with no other shell
        // active, start those instead of stopping (`ActorGraphInterpreter.scala:990-1001`).
        self.absorb_shared_new_shells();
        if self.active_shells.is_empty() {
          continue;
        }
        return;
      }
      self.active_shells.push(shell);
      if needs_resume {
        self.send_resume(shell_id, context);
      }
      return;
    }
    if self.active_shells.is_empty() && self.new_shells.is_empty() {
      self.actor_stopped = true;
    }
  }

  fn process_boundary_envelope(&mut self, envelope: BoundaryEnvelope, context: &ActorContext<'_>) {
    if self.actor_stopped {
      return;
    }
    self.absorb_shared_new_shells();
    let (shell_id, input) = envelope.into_parts();
    if let Some(pos) = self.new_shells.iter().position(|s| s.id() == shell_id) {
      let mut shell = self.new_shells.remove(pos);
      if !shell.is_initialized() {
        self.bind_shell(&mut shell, context);
        shell.init();
      }
      self.active_shells.push(shell);
    }
    let Some(pos) = self.active_shells.iter().position(|s| s.id() == shell_id) else {
      return;
    };
    self.take_queued_resume(pos, false);
    let (spent, needs_resume) = self.active_shells[pos].process_event(input, self.current_limit as usize);
    let spent_u32 = u32::try_from(spent).unwrap_or(u32::MAX);
    self.current_limit = self.current_limit.saturating_sub(spent_u32);
    if self.active_shells[pos].is_interpreter_done() {
      self.complete_shell(shell_id);
    } else if needs_resume {
      self.send_resume(shell_id, context);
    }
  }

  /// Continues a suspended shell in this turn, behind the events that wait already, or in a turn of
  /// its own when this one has no limit left, so that no event of another shell runs its work
  /// (`sendResume`, `ActorGraphInterpreter.scala:804-808,860`).
  fn send_resume(&self, shell_id: u64, context: &ActorContext<'_>) {
    if ShellEventBudget::should_yield_turn(self.current_limit) {
      let self_ref = context.self_ref();
      self_ref.tell(ActorGraphInterpreterCommand::ResumeShell(shell_id), self_ref.no_sender());
    } else {
      self.shared.enqueue(ShortCircuitEvent::ResumeShell(shell_id));
    }
  }

  /// Removes the queued `ResumeShell` of the active shell at `pos`, which is about to run: the run
  /// queues a new one if work is left. With no quota left the shell does not run, and its place in the
  /// queue stays.
  fn take_queued_resume(&self, pos: usize, popped_own_resume: bool) {
    let shell = &self.active_shells[pos];
    if DriverResumeDecision::must_remove_queued_resume(
      self.current_limit > 0,
      shell.is_resume_scheduled(),
      popped_own_resume,
    ) {
      self.shared.remove_resume(shell.id());
    }
  }

  /// Runs an active shell. `popped_own_resume` says that its `ResumeShell` was just taken out of the
  /// short-circuit buffer, so that no other one waits there.
  fn drive_single_shell(
    &mut self,
    shell_id: u64,
    fire_timers: bool,
    popped_own_resume: bool,
    context: &ActorContext<'_>,
  ) {
    if self.actor_stopped {
      return;
    }
    let Some(pos) = self.active_shells.iter().position(|s| s.id() == shell_id) else {
      return;
    };
    self.take_queued_resume(pos, popped_own_resume);
    let (spent, needs_resume) = self.active_shells[pos].drive_step(self.current_limit as usize, fire_timers);
    let spent_u32 = u32::try_from(spent).unwrap_or(u32::MAX);
    self.current_limit = self.current_limit.saturating_sub(spent_u32);
    if self.active_shells[pos].is_interpreter_done() {
      self.complete_shell(shell_id);
    } else if needs_resume {
      self.send_resume(shell_id, context);
    }
  }

  fn short_circuit_batch(&mut self, context: &ActorContext<'_>) {
    while !self.actor_stopped && self.current_limit > 0 {
      self.absorb_shared_new_shells();
      let Some(event) = self.shared.pop_event() else {
        break;
      };
      match event {
        | ShortCircuitEvent::Resume => self.finish_shell_registration_in_actor(context),
        | ShortCircuitEvent::ResumeShell(shell_id) => self.drive_single_shell(shell_id, false, true, context),
        | ShortCircuitEvent::Boundary(envelope) => self.process_boundary_envelope(envelope, context),
      }
    }
    self.update_resume_pending();
  }

  /// Runs the shells that a timer is due for. A timer is an async input of its own shell
  /// (`GraphStage.scala:1959-1981`), so it runs no other one: a suspended shell goes on in its own
  /// `ResumeShell` (`ActorGraphInterpreter.scala:804-808,860`).
  fn fire_due_timers(&mut self, context: &ActorContext<'_>) {
    let due = self.active_shells.iter().filter(|shell| shell.has_due_timer());
    let shell_ids: Vec<u64> = due.map(GraphInterpreterShell::id).collect();
    for shell_id in shell_ids {
      self.drive_single_shell(shell_id, true, false, context);
    }
    self.update_resume_pending();
  }

  /// Arms `Resume` for the events that the short-circuit buffer still holds. A shell that spent the
  /// limit has a `ResumeShell` of its own (`ActorGraphInterpreter.scala:1012-1025`).
  fn update_resume_pending(&mut self) {
    let has_pending_work = self.shared.event_count() > 0;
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
      if !self.resume_pending && !mem::replace(&mut self.timer_tick_sent, true) {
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
    let _guard = ActiveTurnGuard::enter(&self.shared);
    self.init_sub_fusing_materializer(context);
    let mut initial = mem::take(&mut self.active_shells);
    for shell in &mut initial {
      self.bind_shell(shell, context);
      if !shell.is_initialized() {
        shell.init();
      }
    }
    let shell_ids: Vec<u64> = initial.iter().map(GraphInterpreterShell::id).collect();
    self.active_shells = initial;
    self.current_limit = self.sync_processing_limit;
    for shell_id in shell_ids {
      self.drive_single_shell(shell_id, true, false, context);
    }
    self.update_resume_pending();
    if self.active_shells.is_empty() {
      // Only here a shell that is registered but not started does not keep the actor alive:
      // `post_stop` starts and aborts it (`ActorGraphInterpreter.scala:1003-1010,1073-1080`).
      self.actor_stopped = true;
      self.resume_pending = false;
    } else if !self.resume_pending {
      self.short_circuit_batch(context);
    }
    if self.resume_pending {
      self.resume_fire_timers = false;
    }
    // No `Resume` is in flight before the first turn, so a backlog queued before start needs one.
    self.finalize_turn(context, false);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<SnapshotRequest>().is_some() {
      self.absorb_shared_new_shells();
      let self_ref = context.self_ref();
      let snapshot = self.to_snapshot(self_ref.path().to_string());
      context.sender().tell(snapshot, self_ref);
      return Ok(());
    }
    let Some(command) = message.downcast_ref::<ActorGraphInterpreterCommand>() else {
      context.unhandled(message);
      return Ok(());
    };
    let _guard = ActiveTurnGuard::enter(&self.shared);
    let was_resume_pending = self.resume_pending;
    match command {
      | ActorGraphInterpreterCommand::TimerTick => {
        self.cancel_scheduled_timer();
        self.timer_tick_sent = false;
        if !self.resume_pending {
          self.current_limit = self.sync_processing_limit;
        }
        self.fire_due_timers(context);
        self.short_circuit_batch(context);
        if self.resume_pending && !was_resume_pending {
          self.resume_fire_timers = false;
        }
        self.finalize_turn(context, was_resume_pending);
      },
      | ActorGraphInterpreterCommand::BoundaryEvent(boxed) => {
        // Every message gets the full limit, also while a `Resume` is in flight
        // (`ActorGraphInterpreter.scala:1047-1050`).
        self.current_limit = self.sync_processing_limit;
        if let Some(envelope) = boxed.take() {
          self.process_boundary_envelope(envelope, context);
          self.short_circuit_batch(context);
        }
        self.finalize_turn(context, was_resume_pending);
      },
      | ActorGraphInterpreterCommand::ResumeShell(shell_id) => {
        self.current_limit = self.sync_processing_limit;
        self.drive_single_shell(*shell_id, false, false, context);
        self.short_circuit_batch(context);
        self.finalize_turn(context, was_resume_pending);
      },
      | ActorGraphInterpreterCommand::RegisterShell(boxed) => {
        self.current_limit = self.sync_processing_limit;
        if let Some(shell) = boxed.take() {
          self.register_shell(*shell);
          self.short_circuit_batch(context);
        }
        self.finalize_turn(context, was_resume_pending);
      },
      | ActorGraphInterpreterCommand::RescheduleTimers => {
        if let Some(scheduled) = &self.timer_wake_scheduled {
          scheduled.store(false, Ordering::Release);
        }
        self.sync_timers(context);
      },
      | ActorGraphInterpreterCommand::Resume => {
        let fire_timers = self.resume_fire_timers;
        self.resume_pending = false;
        self.current_limit = self.sync_processing_limit;
        if fire_timers {
          // Due timers poll before the short-circuit backlog can spend the whole budget.
          self.fire_due_timers(context);
        }
        self.short_circuit_batch(context);
        self.resume_fire_timers = if self.resume_pending { !fire_timers } else { true };
        self.finalize_turn(context, false);
      },
      | ActorGraphInterpreterCommand::Shutdown => context.stop(&context.self_ref()),
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    let _guard = ActiveTurnGuard::enter(&self.shared);
    self.tear_down();
    Ok(())
  }
}
