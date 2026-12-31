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

//! Single-island `GraphInterpreter` driving `StageLogic` and `Connection`
//! (`GraphInterpreter.scala`).

#[cfg(test)]
#[path = "graph_interpreter_test.rs"]
mod tests;

use alloc::{boxed::Box, collections::VecDeque, format, string::String, vec::Vec};
use core::{mem, time::Duration};

use fraktor_actor_port::{execution_host, PanicPayload};
use fraktor_stream_domain::{
  interpreter::{ChaseBudget, EventBudget, StagePanicDecision, StagePanicMoment, StagePanicVerdict},
  port::{PortEvent, PortPhase, PortState},
};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;

use super::{
  stage_error_log::{StageErrorLog, StageMoment},
  Connection, ConnectionSnapshotState, RunningInterpreterSnapshot,
};
use crate::kernel::{
  boundary::ActorOutputBoundary,
  error::{AbruptTerminationError, StreamError},
  materializer::SubFusingActorMaterializer,
  shape::{InletId, OutletId},
  stage::{
    callback::StageSharedEnv, AsyncBinding, AsyncInput, AsyncInputHost, AsyncInputQueue, BoundaryAbortHook, InHandler,
    InletHandler, OutHandler, OutletHandler, StageContext, StageLogic,
  },
  stage_actor::{StageActorInput, StreamSupervisor},
  sync::Arc,
};

const DEFAULT_CHASE_LIMIT: u32 = 16;
const DEFAULT_INPUT_BUFFER_MAX: u32 = 16;

const fn abort_limit(input_buffer_max: u32) -> usize {
  (input_buffer_max as usize).saturating_mul(16 * 2)
}

/// Borrows everything but the stage of `$parts` for one callback. A method cannot, because the
/// stage stays borrowed beside it.
macro_rules! stage_context {
  ($interpreter:ident, $parts:expr) => {
    StageContext::new(
      &mut $interpreter.connections,
      &mut $interpreter.event_queue,
      &mut $interpreter.chase_budget,
      &mut $interpreter.chased_push,
      &mut $interpreter.chased_pull,
      $parts,
      &mut $interpreter.pending_finalizations,
    )
  };
}

type PushInstrumentationHook = Box<dyn FnMut(usize) + Send>;

/// Single-threaded graph interpreter for one fused stream island.
pub struct GraphInterpreter {
  stages: Vec<StageLogic>,
  connections: Vec<Connection>,
  event_queue: VecDeque<usize>,
  chase_limit: u32,
  chase_budget: ChaseBudget,
  chased_push: Option<usize>,
  chased_pull: Option<usize>,
  /// Whether the chased pulls of the current event run, so that a push that they chase goes to the queue.
  chasing_pulls: bool,
  /// The stage that ran last. It keeps its name here until the next event, its release or `finish`
  /// (`GraphInterpreter.scala:394,650,821`), so it does not say that the stage runs right now.
  active_stage: Option<usize>,
  /// Whether a port event runs the code of `active_stage`, so that a panic is a failure of that stage. A panic of
  /// anything else goes to the caller of [`execute`](Self::execute), as Pekko catches around the events alone
  /// (`GraphInterpreter.scala:509-515`).
  port_event_runs: bool,
  /// Whether a panic of the running callback fails `active_stage` without a log.
  active_silent_stop: bool,
  initialized_stages: usize,
  running_stages: usize,
  pending_finalizations: usize,
  initialized: bool,
  finished: bool,
  fuzzing_state: Option<u64>,
  push_hook: Option<PushInstrumentationHook>,
  async_inputs: Arc<AsyncInputQueue>,
  deferred_stage_drains: Vec<usize>,
  supervisor: Option<StreamSupervisor>,
  sub_fusing_materializer: Option<SubFusingActorMaterializer>,
  error_log: StageErrorLog,
  stage_errors_default_log_level: LogLevel,
  supervisor_abort: Option<(StreamSupervisor, u64)>,
  output_boundaries: Vec<BoundaryAbortHook>,
  /// Whether a stage has a batch to flush. Only the creation of a stage installs the flush hook.
  has_output_boundaries: bool,
  abort_limit: usize,
  executed_events: usize,
}

impl GraphInterpreter {
  /// Creates a new interpreter owning `stages` and `connections` with default `ChaseLimit = 16`.
  #[must_use]
  pub fn new(stages: Vec<StageLogic>, connections: Vec<Connection>) -> Self {
    let running_stages = stages.len();
    let has_output_boundaries = stages.iter().any(StageLogic::has_boundary_flush);
    Self {
      stages,
      connections,
      event_queue: VecDeque::new(),
      chase_limit: DEFAULT_CHASE_LIMIT,
      chase_budget: ChaseBudget::new(0, 0),
      chased_push: None,
      chased_pull: None,
      chasing_pulls: false,
      active_stage: None,
      port_event_runs: false,
      active_silent_stop: false,
      initialized_stages: 0,
      running_stages,
      pending_finalizations: 0,
      initialized: false,
      finished: false,
      fuzzing_state: None,
      push_hook: None,
      async_inputs: Arc::new(AsyncInputQueue::new()),
      deferred_stage_drains: Vec::new(),
      supervisor: None,
      sub_fusing_materializer: None,
      error_log: StageErrorLog::default(),
      stage_errors_default_log_level: LogLevel::Error,
      supervisor_abort: None,
      output_boundaries: Vec::new(),
      has_output_boundaries,
      abort_limit: abort_limit(DEFAULT_INPUT_BUFFER_MAX),
      executed_events: 0,
    }
  }

  /// Runs the interpreter under `supervisor`, the materializer's supervisor actor that hosts its
  /// stage actors (`Materializer.supervisor`) and aborts the interpreter when it stops
  /// (`ActorGraphInterpreter.postStop`, `ActorGraphInterpreter.scala:1074-1079`).
  #[must_use]
  pub fn with_supervisor(mut self, supervisor: StreamSupervisor) -> Self {
    self.release_supervisor_abort();
    let queue = Arc::downgrade(&self.async_inputs);
    // The path, not the `ActorRef`: the supervisor keeps this hook and must not keep itself alive.
    let path = supervisor.actor_ref().path();
    let id = supervisor.hold_abort(Box::new(move || {
      if let Some(queue) = queue.upgrade() {
        let message = format!("Processor actor [{path}] terminated abruptly");
        let error = StreamError::from_error(AbruptTerminationError::new(message));
        queue.send(AsyncInput::Abort { error });
      }
    }));
    if let Some(id) = id {
      self.supervisor_abort = Some((supervisor.clone(), id));
    }
    self.error_log = StageErrorLog::of_actor(&supervisor);
    self.stage_errors_default_log_level = supervisor.stage_errors_default_log_level();
    self.supervisor = Some(supervisor);
    self
  }

  /// Logs the errors of the stages to the actor system of `supervisor` with `source`, the path of
  /// the actor that runs this interpreter, as their source (`ActorGraphInterpreter.scala:691`).
  #[must_use]
  pub(crate) fn with_error_log_of(mut self, supervisor: &StreamSupervisor, source: String) -> Self {
    self.error_log = StageErrorLog::of(supervisor, source);
    self.stage_errors_default_log_level = supervisor.stage_errors_default_log_level();
    self
  }

  /// Limits the events that an abort runs to those of an island whose input buffer holds
  /// `input_buffer_max` elements (`abortLimit`, `ActorGraphInterpreter.scala:725-728`).
  #[must_use]
  pub(crate) const fn with_input_buffer_max(mut self, input_buffer_max: u32) -> Self {
    self.abort_limit = abort_limit(input_buffer_max);
    self
  }

  /// Attaches an [`ActorOutputBoundary`] to be failed directly with [`AbruptTerminationError`] if
  /// this interpreter aborts (`GraphInterpreterShell.tryAbort`, `ActorGraphInterpreter.scala:887-942`).
  ///
  /// Holds only a weak reference so the interpreter does not retain the boundary after normal
  /// completion or cancellation.
  pub fn attach_output_boundary<T: Send + 'static>(&mut self, boundary: &Arc<ActorOutputBoundary<T>>) {
    let weak = Arc::downgrade(boundary);
    self.output_boundaries.push(Box::new(move |error| {
      if let Some(boundary) = weak.upgrade() {
        boundary.abort(error);
      }
      Ok(())
    }));
  }

  fn release_supervisor_abort(&mut self) {
    if let Some((supervisor, id)) = self.supervisor_abort.take() {
      supervisor.release_abort(id);
    }
  }

  /// Runs up to one drain batch of `stage`'s actor messages and returns how many ran
  /// (`LazyDispatch.drain`, `GraphStage.scala:425-475`). The first message is the input itself;
  /// each later one costs one of `event_limit`, like the events the messages cause, and the
  /// messages that do not fit wait for the next drain.
  fn drain_stage_actor(&mut self, stage: usize, event_limit: usize) -> usize {
    let Some(actor) = self.stages[stage].stage_actor() else {
      return 0;
    };
    let Some(mailbox) = actor.mailbox() else {
      return 0;
    };
    let batch = actor.drain_batch();
    let mut remaining = event_limit;
    if self.is_suspended() {
      remaining -= self.execute(remaining);
      if self.is_suspended() {
        self.deferred_stage_drains.push(stage);
        return 0;
      }
    }
    let mut processed = 0;
    while processed < batch {
      if processed > 0 {
        let Some(left) = remaining.checked_sub(1) else {
          break;
        };
        remaining = left;
      }
      if self.stages[stage].is_finalized() {
        return processed;
      }
      let Some((sender, message)) = mailbox.poll() else {
        break;
      };
      self.invoke_stage_callback(stage, |cx| cx.receive_stage_actor_message(StageActorInput { sender, message }));
      if self.is_suspended() {
        remaining -= self.execute(remaining);
      }
      processed += 1;
      if self.is_suspended() && !self.stages[stage].is_finalized() {
        self.deferred_stage_drains.push(stage);
        return processed;
      }
    }
    mailbox.finish_batch();
    processed
  }

  /// Overrides the `ChaseLimit` (e.g. `0` to disable event chasing for `PortTestSetup(false)`).
  #[must_use]
  pub fn with_chase_limit(mut self, limit: u32) -> Self {
    self.chase_limit = limit;
    self
  }

  /// Enables deterministic fuzzing mode (`ChaseLimit = 0`, randomized queue dequeue with `seed`).
  #[must_use]
  pub fn with_fuzzing_seed(mut self, seed: u64) -> Self {
    self.chase_limit = 0;
    self.fuzzing_state = Some(if seed == 0 { 0x9E37_79B9_7F4A_7C15 } else { seed });
    self
  }

  /// Registers a `processPush` instrumentation hook (Rust alternative to
  /// `InstrumentationPointsSpec`).
  pub fn set_push_instrumentation_hook(&mut self, hook: impl FnMut(usize) + Send + 'static) {
    self.push_hook = Some(Box::new(hook));
  }

  /// Attaches the enclosing actor's [`SubFusingActorMaterializer`] before [`init`](Self::init)
  /// (`GraphInterpreter.init(subMat)`, `ActorGraphInterpreter.scala:777`).
  pub fn set_sub_fusing_materializer(&mut self, materializer: SubFusingActorMaterializer) {
    self.sub_fusing_materializer = Some(materializer);
  }

  /// Returns the [`SubFusingActorMaterializer`] attached to this interpreter, if any
  /// (`GraphInterpreter.subFusingMaterializer`).
  #[must_use]
  pub const fn sub_fusing_materializer(&self) -> Option<&SubFusingActorMaterializer> {
    self.sub_fusing_materializer.as_ref()
  }

  /// Flushes sender-side batches on all output boundary stages in this interpreter
  /// (`GraphInterpreterShell.flushOutputs`, `ActorGraphInterpreter.scala:878-885`).
  pub fn flush_outputs(&self) {
    if !self.has_output_boundaries {
      return;
    }
    for stage in &self.stages {
      stage.flush_boundary();
    }
  }

  /// Runs `preStart` once on every stage in order (`GraphInterpreter.scala:358-376`).
  pub fn init(&mut self) {
    if self.initialized || self.finished {
      return;
    }
    self.initialized = true;
    self.chase_budget = ChaseBudget::new(0, 0);
    let shared_env = (self.supervisor.is_some() || self.sub_fusing_materializer.is_some())
      .then(|| Arc::new(StageSharedEnv::new(self.supervisor.clone(), self.sub_fusing_materializer.clone())));
    for stage_id in 0..self.stages.len() {
      // beforePreStart: the stage's async callbacks start before its preStart (GraphStage.scala:1647-1650).
      let binding = AsyncBinding::new(Arc::downgrade(&self.async_inputs), stage_id);
      self.stages[stage_id].bind_async(binding, shared_env.clone());
      self.stages[stage_id].mark_started();
      self.initialized_stages = stage_id + 1;
      if let Err(error) = self.run_pre_start(stage_id) {
        self.log_failure(StagePanicMoment::PreStart, stage_id, &error);
        self.fail_active_stage(stage_id, error);
      }
      self.after_stage_has_run(stage_id);
    }
  }

  /// Returns the queue of the async inputs that the stages' callbacks and lazy stage actors delivered.
  #[must_use]
  pub fn async_inputs(&self) -> &AsyncInputQueue {
    &self.async_inputs
  }

  pub(crate) fn bind_async_host(&self, host: &AsyncInputHost) {
    self.async_inputs.bind_host(host);
  }

  pub(crate) fn clear_async_host(&self) {
    self.async_inputs.clear_host();
  }

  /// Returns how many events [`execute`](Self::execute) has run so far, wrapping on overflow.
  pub(crate) const fn executed_events(&self) -> usize {
    self.executed_events
  }

  /// Takes up to `input_limit` queued async inputs in arrival order, runs each in its stage followed
  /// by up to `event_limit` events of the work it caused, and returns how many inputs ran
  /// (`ActorGraphInterpreter`'s `AsyncInput`, `GraphInterpreter.runAsyncInput`). An input of a stage
  /// that has stopped is dropped without running and is not counted.
  pub fn run_async_inputs(&mut self, input_limit: usize, event_limit: usize) -> usize {
    let mut ran = 0;
    for _ in 0..input_limit {
      let Some(input) = self.async_inputs.pop() else {
        break;
      };
      ran += usize::from(self.run_async_input(input, event_limit) > 0);
    }
    ran
  }

  /// Runs `input` with up to `event_limit` units of work beyond its own and returns the handlers it
  /// ran: one per input, one per lazy stage-actor message, and none for a dropped input.
  pub(crate) fn run_async_input(&mut self, input: AsyncInput, event_limit: usize) -> usize {
    match input {
      | AsyncInput::Callback { stage, action } => {
        if !self.takes_input_of(stage) {
          drop(action);
          return 0;
        }
        self.invoke_stage_callback(stage, action);
        self.execute(event_limit);
        1
      },
      | AsyncInput::Boundary { stage, action } => {
        if !self.takes_input_of(stage) {
          drop(action);
          return 0;
        }
        self.invoke_boundary(stage, action);
        self.execute(event_limit);
        1
      },
      | AsyncInput::StageActorDrain { stage } => {
        if !self.takes_input_of(stage) {
          return 0;
        }
        // `runAsyncInput` names the stage before it calls the drain (`GraphInterpreter.scala:623-625`), so the name also
        // changes when events wait and the drain puts its messages off (`GraphStage.scala:431-435`).
        self.active_stage = Some(stage);
        self.drain_stage_actor(stage, event_limit).max(1)
      },
      | AsyncInput::Abort { error } => {
        if self.finished || self.is_completed() {
          return 0;
        }
        self.try_abort(error);
        1
      },
    }
  }

  /// Whether the inputs of `stage` still run (`isStageCompleted`, `GraphInterpreter.scala:584,617`).
  fn takes_input_of(&self, stage: usize) -> bool {
    self.initialized && !self.finished && !self.stages[stage].is_finalized()
  }

  fn discard_async_inputs(&self, stage: usize) {
    let discarded = self.async_inputs.discard_stage(stage);
    drop(discarded);
  }

  /// Processes up to `event_limit` queued events (plus bounded chasing) and returns the number of
  /// top-level events processed (`GraphInterpreter.scala:491-580`).
  pub fn execute(&mut self, event_limit: usize) -> usize {
    if !self.initialized || self.finished {
      return 0;
    }
    let effective_chase_limit = if self.fuzzing_state.is_some() { 0 } else { self.chase_limit };
    let mut budget = EventBudget::new(u32::try_from(event_limit).unwrap_or(u32::MAX));
    // One catch for the whole loop: only a panic pays for entering it again. The budget stays
    // outside, so an event that panicked still counts.
    while let Err(payload) = execution_host().catch(&mut || self.run_events(&mut budget, effective_chase_limit)) {
      self.recover_from_panic(payload);
    }
    self.chase_budget = self.chase_budget.abort();
    self.executed_events = self.executed_events.wrapping_add(budget.processed as usize);
    if !self.is_suspended() {
      for stage in mem::take(&mut self.deferred_stage_drains) {
        if let Some(mailbox) = self.stages[stage].stage_actor().and_then(|actor| actor.mailbox()) {
          mailbox.finish_batch();
        }
      }
    }
    self.flush_outputs();
    if self.is_completed() {
      self.release_supervisor_abort();
      self.output_boundaries.clear();
      self.sub_fusing_materializer = None;
    }
    budget.processed as usize
  }

  /// Abruptly terminates this interpreter (`GraphInterpreterShell.tryAbort`,
  /// `ActorGraphInterpreter.scala:887-942`).
  ///
  /// When already finished or completed this is a no-op. Otherwise the input boundaries of a started
  /// interpreter fail with `error`, and the stages behind them handle that failure like any other: a
  /// recovery stage may replace it. Then every remaining stage receives `postStop`, and the output
  /// boundaries that have not ended by then fail directly with `error`. In a graph without an input
  /// boundary no stage sees a failure.
  pub fn try_abort(&mut self, error: StreamError) {
    if self.finished || self.is_completed() {
      return;
    }
    self.release_supervisor_abort();
    if self.initialized {
      for stage in 0..self.stages.len() {
        if let Some(hook) = self.stages[stage].take_input_abort() {
          let error = error.clone();
          self.invoke_boundary(stage, |cx| hook(cx, error));
        }
      }
      self.execute(self.abort_limit);
    }
    let mut boundary_aborts = mem::take(&mut self.output_boundaries);
    for stage in &mut self.stages {
      if let Some(hook) = stage.take_boundary_abort() {
        boundary_aborts.push(hook);
      }
    }
    self.finish();
    for hook in boundary_aborts {
      // A second failure during abort cannot replace the original reason or skip a sibling.
      StreamError::run_cleanup(|| hook(error.clone()));
    }
  }

  /// Finalizes all remaining started stages and releases all stage/connection references
  /// without resetting `running_stages` or queue state (`GraphInterpreter.scala:381-410`).
  pub fn finish(&mut self) {
    if self.finished {
      return;
    }
    self.finished = true;
    // Pekko resets the name after the last `postStop` (`GraphInterpreter.scala:394`). It goes first here, because a
    // second `finish` does nothing, and the destructor of a handler can panic below. No `postStop` can read it.
    self.active_stage = None;
    self.release_supervisor_abort();
    self.sub_fusing_materializer = None;
    self.output_boundaries.clear();
    self.deferred_stage_drains.clear();
    for stage_id in 0..self.stages.len() {
      if let Err(error) = self.stages[stage_id].force_finalize() {
        self.log_failure(StagePanicMoment::PostStop, stage_id, &error);
      }
    }
    // Every stage stopped: the queued inputs are dropped at once, outside the queue's lock.
    self.async_inputs.clear_host();
    let discarded = self.async_inputs.take_all();
    drop(discarded);
    self.pending_finalizations = 0;
    self.chased_push = None;
    self.chased_pull = None;
    self.chase_budget = self.chase_budget.abort();
    for conn in &mut self.connections {
      conn.clear_all();
    }
  }

  /// Returns `true` when unprocessed events remain queued or chased (`GraphInterpreter.scala:344`).
  #[must_use]
  pub fn is_suspended(&self) -> bool {
    !self.event_queue.is_empty() || self.chased_push.is_some() || self.chased_pull.is_some()
  }

  /// Returns `true` when all stages finalized normally and no events remain
  /// (`GraphInterpreter.scala:349`).
  #[must_use]
  pub fn is_completed(&self) -> bool {
    !self.is_suspended() && self.running_stages == 0
  }

  /// Returns the id of the stage that ran last (`GraphInterpreter.scala:246`).
  ///
  /// It is still there after [`execute`](Self::execute) has returned, also when the interpreter is suspended. It is
  /// `None` before the first event, after the release of that stage and after [`finish`](Self::finish).
  #[must_use]
  pub const fn active_stage(&self) -> Option<usize> {
    self.active_stage
  }

  /// Returns whether `finish()` has been executed.
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    self.finished
  }

  /// Returns a diagnostic snapshot of the interpreter (`GraphInterpreter.scala:944-984`).
  #[must_use]
  pub fn to_snapshot(&self) -> RunningInterpreterSnapshot {
    let stage_labels: Vec<String> = self
      .stages
      .iter()
      .map(|stage| if stage.is_finalized() { String::from("<completed>") } else { String::from(stage.label()) })
      .collect();
    let label_for = |opt_id: Option<usize>| -> String {
      opt_id.and_then(|id| stage_labels.get(id)).cloned().unwrap_or_else(|| String::from("<completed>"))
    };
    let connections = self
      .connections
      .iter()
      .map(|conn| {
        let ps = conn.port_state();
        let state = if ps.in_closed || ps.out_closed {
          ConnectionSnapshotState::Closed
        } else if matches!(ps.phase, PortPhase::InReady | PortPhase::Pushing) {
          ConnectionSnapshotState::ShouldPull
        } else {
          ConnectionSnapshotState::ShouldPush
        };
        (label_for(conn.snapshot_in_stage()), label_for(conn.snapshot_out_stage()), state)
      })
      .collect();
    let running_stages = self.stages.iter().filter(|s| !s.is_finalized()).count();
    RunningInterpreterSnapshot { stage_labels, connections, running_stages, is_suspended: self.is_suspended() }
  }

  /// Returns a read-only reference to stage `stage_id`.
  #[must_use]
  pub fn stage(&self, stage_id: usize) -> &StageLogic {
    &self.stages[stage_id]
  }

  /// Returns a read-only reference to connection `conn_id`.
  #[must_use]
  pub fn connection(&self, conn_id: usize) -> &Connection {
    &self.connections[conn_id]
  }

  /// Returns the current [`PortState`] of connection `conn_id`.
  #[must_use]
  pub fn port_state(&self, conn_id: usize) -> PortState {
    self.connections[conn_id].port_state()
  }

  /// Runs a fallible external/async callback on `stage_id` through the interpreter's panic/error
  /// boundary. As in Pekko, the stage becomes the [`active_stage`](Self::active_stage), and a failure
  /// of such a callback fails the stage without a log (`runAsyncInput`, `GraphInterpreter.scala:583-607`).
  pub fn invoke_stage_callback(
    &mut self,
    stage_id: usize,
    action: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>,
  ) {
    if self.finished || self.stages[stage_id].is_finalized() {
      return;
    }
    self.active_stage = Some(stage_id);
    self.invoke_boundary(stage_id, action);
  }

  /// Like [`invoke_stage_callback`](Self::invoke_stage_callback) for a signal from outside the island. Pekko calls
  /// the boundary stage directly, so it leaves the active stage as it is (`ActorGraphInterpreter.scala:73-79,901`).
  fn invoke_boundary(
    &mut self,
    stage_id: usize,
    action: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>,
  ) {
    if self.finished || self.stages[stage_id].is_finalized() {
      return;
    }
    let outcome = self.run_stage_action(stage_id, action);
    if let Err(error) = outcome {
      self.log_failure(StagePanicMoment::AsyncCallback, stage_id, &error);
      self.fail_active_stage(stage_id, error);
    }
    self.after_stage_has_run(stage_id);
  }

  /// Fires the elapsed `CancellationStrategy::AfterDelay` timer of `inlet` on `stage_id`, as the
  /// island's scheduler does once that inlet's delay passed (`GraphStage.scala:779-784`), and
  /// returns whether the deferred cancellation reached upstream.
  pub fn fire_cancellation_timer(&mut self, stage_id: usize, inlet: InletId) -> bool {
    let mut fired = false;
    self.invoke_stage_callback(stage_id, |cx| {
      fired = cx.fire_deferred_cancellation(inlet);
      Ok(())
    });
    fired
  }

  /// Returns the `AfterDelay` delay of the stage at `stage_id`, if its strategy defers cancellation.
  pub(crate) fn cancellation_delay(&self, stage_id: usize) -> Option<Duration> {
    self.stages[stage_id].cancellation_strategy().delay()
  }

  /// Returns `(stage_id, inlet)` for every `AfterDelay` cancellation waiting for its timer.
  #[must_use]
  pub fn pending_cancellation_timers(&self) -> Vec<(usize, InletId)> {
    (0..self.stages.len())
      .flat_map(|id| self.stages[id].pending_cancellation_inlets().into_iter().map(move |inlet| (id, inlet)))
      .collect()
  }

  /// Runs an external operation inside `StageContext` for `stage_id`.
  pub fn with_stage_context<R>(
    &mut self,
    stage_id: usize,
    action: impl FnOnce(&mut StageContext<'_>) -> R,
  ) -> Option<R> {
    if self.finished || self.stages[stage_id].is_finalized() {
      return None;
    }
    let parts = self.stages[stage_id].split_parts_mut();
    let mut cx = stage_context!(self, parts);
    let result = action(&mut cx);
    self.after_stage_has_run(stage_id);
    Some(result)
  }

  fn dequeue_connection(&mut self) -> Option<usize> {
    if self.event_queue.is_empty() {
      return None;
    }
    if let Some(ref mut state) = self.fuzzing_state {
      let mut x = *state;
      x ^= x << 13;
      x ^= x >> 7;
      x ^= x << 17;
      *state = x;
      let idx = (x as usize) % self.event_queue.len();
      self.event_queue.swap(0, idx);
    }
    let conn_id = self.event_queue.pop_front()?;
    self.connections[conn_id].set_queued(false);
    Some(conn_id)
  }

  /// Runs queued events and the events that they chase until `budget` or the queue is empty. First it ends the
  /// chase that a panic of a supervised function interrupted.
  fn run_events(&mut self, budget: &mut EventBudget, chase_limit: u32) {
    self.drain_chased_events();
    while let Some(next_budget) = budget.consume_one() {
      let Some(conn_id) = self.dequeue_connection() else {
        break;
      };
      *budget = next_budget;
      self.chase_budget = ChaseBudget::new(chase_limit, budget.remaining());
      self.process_event(conn_id);
      self.drain_chased_events();
    }
  }

  /// Fails the stage whose port event panicked. A logged failure aborts chasing (`reportStageError`,
  /// `GraphInterpreter.scala:454-485`). A silent one is the `failStage` of the operator itself
  /// (`Ops.scala:73-81`), so what other stages chased goes on in the same event (`:540-569`).
  fn recover_from_panic(&mut self, payload: PanicPayload) {
    let stage_code_runs = mem::take(&mut self.port_event_runs);
    let verdict = self.panic_verdict(StagePanicMoment::PortEvent, self.active_stage, stage_code_runs);
    let Some(stage_id) = self.active_stage.filter(|_| verdict != StagePanicVerdict::ReThrow) else {
      execution_host().resume(payload);
    };
    let error = StreamError::from_panic_payload(payload);
    if verdict == StagePanicVerdict::LogAndFail {
      self.report_stage_error(stage_id, error);
    } else {
      let parts = self.stages[stage_id].split_parts_mut();
      stage_context!(self, parts).fail_stage(error);
    }
    self.after_stage_has_run(stage_id);
  }

  const fn panic_verdict(
    &self,
    moment: StagePanicMoment,
    stage: Option<usize>,
    stage_code_runs: bool,
  ) -> StagePanicVerdict {
    StagePanicDecision::classify(moment, stage.is_some(), stage_code_runs, self.active_silent_stop).verdict()
  }

  /// Runs the chased pushes, then the chased pulls. A push that a pull chases goes to the queue
  /// (`GraphInterpreter.scala:540-569`).
  fn drain_chased_events(&mut self) {
    while !self.chasing_pulls {
      let Some(conn_id) = self.chased_push.take() else {
        break;
      };
      self.connections[conn_id].set_chased_push(false);
      self.deliver_push(conn_id);
    }
    while let Some(conn_id) = self.chased_pull.take() {
      self.chasing_pulls = true;
      self.connections[conn_id].set_chased_pull(false);
      self.deliver_pull(conn_id);
    }
    self.chasing_pulls = false;
    if let Some(conn_id) = self.chased_push.take() {
      self.connections[conn_id].set_chased_push(false);
      self.enqueue_raw(conn_id);
    }
  }

  fn enqueue_raw(&mut self, conn_id: usize) {
    if !self.connections[conn_id].is_queued() {
      self.connections[conn_id].set_queued(true);
      self.event_queue.push_back(conn_id);
    }
  }

  fn process_event(&mut self, conn_id: usize) {
    self.active_stage = None;
    match self.connections[conn_id].port_state().decode_event() {
      | PortEvent::Push | PortEvent::PushThenClose => self.deliver_push(conn_id),
      | PortEvent::Pull => self.deliver_pull(conn_id),
      | PortEvent::Cancel => self.deliver_cancel(conn_id),
      | PortEvent::Complete => self.deliver_complete(conn_id),
      | PortEvent::Fail => self.deliver_fail(conn_id),
      | PortEvent::NoEvent => {},
    }
  }

  fn deliver_push(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_push() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    self.connections[conn_id].deliver_slot();
    if transition.enqueue {
      self.enqueue_raw(conn_id);
    }
    if let Some(mut hook) = self.push_hook.take() {
      if execution_host().catch(&mut || hook(conn_id)).is_err() {
        // Isolate instrumentation hook panic so delivery and chasing continue.
      }
      self.push_hook = Some(hook);
    }
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if self.stages[stage_id].is_inlet_cancel_deferred(in_idx) {
        // `EagerTerminateInput` ignores the push, and the element stays available to `grab` until
        // the timer cancels the inlet (`GraphStage.scala:142-145,775-788`).
        self.active_stage = Some(stage_id);
        return;
      }
      if self.stages[stage_id].is_reading(in_idx) {
        self.active_silent_stop = false;
        let inlet = InletId::new(in_idx);
        self.run_without_handler(stage_id, |cx| {
          cx.reading_mut(inlet).take().map_or(Ok(()), |reading| reading.on_push(cx, inlet))
        });
        return;
      }
      self.active_silent_stop = self.stages[stage_id].silent_stop_on_push();
      self.run_in_handler(stage_id, in_idx, |mut handler, cx| handler.on_push(cx));
    }
  }

  fn deliver_pull(&mut self, conn_id: usize) {
    let Some(next) = self.connections[conn_id].port_state().deliver_pull() else {
      return;
    };
    self.connections[conn_id].set_port_state(next);
    if let Some((stage_id, out_idx)) = self.connections[conn_id].out_owner() {
      if self.stages[stage_id].is_finalized() {
        return;
      }
      if self.stages[stage_id].has_pending_emit(out_idx) {
        self.active_silent_stop = false;
        self.run_without_handler(stage_id, |cx| cx.flush_one_pending_emit(OutletId::new(out_idx)));
        return;
      }
      self.active_silent_stop = self.stages[stage_id].silent_stop_on_pull();
      self.run_out_handler(stage_id, out_idx, |mut handler, cx| handler.on_pull(cx));
    }
  }

  fn deliver_cancel(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_cancel() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    let cause = self.connections[conn_id].take_cancel_cause();
    if let Some((stage_id, out_idx)) = self.connections[conn_id].out_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      self.active_silent_stop = false;
      self.run_out_handler(stage_id, out_idx, |mut handler, cx| handler.on_downstream_finish(cx, cause));
    }
  }

  fn deliver_complete(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_complete_or_fail() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      self.active_silent_stop = false;
      if self.stages[stage_id].is_inlet_cancel_deferred(in_idx) {
        self.stages[stage_id].mark_deferred_inlet_terminated(in_idx);
        self.run_without_handler(stage_id, |cx| {
          cx.complete_stage();
          Ok(())
        });
      } else {
        self.run_in_handler(stage_id, in_idx, |mut handler, cx| {
          cx.reading_mut(InletId::new(in_idx)).take().map_or(Ok(()), |reading| reading.on_upstream_finish(cx))?;
          handler.on_upstream_finish(cx)
        });
      }
    }
  }

  fn deliver_fail(&mut self, conn_id: usize) {
    let Some(transition) = self.connections[conn_id].port_state().deliver_complete_or_fail() else {
      return;
    };
    self.connections[conn_id].set_port_state(transition.state);
    let error =
      self.connections[conn_id].take_failure().unwrap_or_else(|| StreamError::from_message("upstream failed"));
    if let Some((stage_id, in_idx)) = self.connections[conn_id].in_owner() {
      if transition.closed_port {
        self.record_stage_closed_port(stage_id);
      }
      if self.stages[stage_id].is_finalized() {
        return;
      }
      self.active_silent_stop = false;
      if self.stages[stage_id].is_inlet_cancel_deferred(in_idx) {
        self.stages[stage_id].mark_deferred_inlet_terminated(in_idx);
        self.run_without_handler(stage_id, |cx| {
          cx.fail_stage(error);
          Ok(())
        });
      } else {
        self.run_in_handler(stage_id, in_idx, |mut handler, cx| {
          drop(cx.reading_mut(InletId::new(in_idx)).take());
          handler.on_upstream_failure(cx, error)
        });
      }
    }
  }

  /// Runs a port event of inlet `index` in its handler. A panic unwinds to [`execute`](Self::execute).
  fn run_in_handler(
    &mut self,
    stage_id: usize,
    index: usize,
    event: impl FnOnce(InletHandler<'_>, &mut StageContext<'_>) -> Result<(), StreamError>,
  ) {
    self.begin_port_event(stage_id);
    let outcome = match self.stages[stage_id].split_in_handler_and_parts_mut(index) {
      | Some((handler, parts)) => event(handler, &mut stage_context!(self, parts)),
      | None => Ok(()),
    };
    self.finish_port_event(stage_id, outcome);
  }

  /// Like [`run_in_handler`](Self::run_in_handler), for outlet `index`.
  fn run_out_handler(
    &mut self,
    stage_id: usize,
    index: usize,
    event: impl FnOnce(OutletHandler<'_>, &mut StageContext<'_>) -> Result<(), StreamError>,
  ) {
    self.begin_port_event(stage_id);
    let outcome = match self.stages[stage_id].split_out_handler_and_parts_mut(index) {
      | Some((handler, parts)) => event(handler, &mut stage_context!(self, parts)),
      | None => Ok(()),
    };
    self.finish_port_event(stage_id, outcome);
  }

  /// Runs a port event that the interpreter handles for the stage.
  fn run_without_handler(
    &mut self,
    stage_id: usize,
    event: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>,
  ) {
    self.begin_port_event(stage_id);
    let parts = self.stages[stage_id].split_parts_mut();
    let outcome = event(&mut stage_context!(self, parts));
    self.finish_port_event(stage_id, outcome);
  }

  /// Makes `stage_id` the active stage, whose code runs until [`finish_port_event`](Self::finish_port_event)
  /// (`GraphInterpreter.scala:664,684,714,725`).
  const fn begin_port_event(&mut self, stage_id: usize) {
    self.active_stage = Some(stage_id);
    self.port_event_runs = true;
  }

  /// Ends a port event that did not panic. The stage stays the active one. An error that it returned is
  /// always logged. Every port that closes a stage counts in `pending_finalizations`
  /// (`GraphInterpreter.scala:513-515`).
  fn finish_port_event(&mut self, stage_id: usize, outcome: Result<(), StreamError>) {
    self.port_event_runs = false;
    if let Err(error) = outcome {
      self.report_stage_error(stage_id, error);
    }
    if self.pending_finalizations > 0 {
      self.after_stage_has_run(stage_id);
    }
  }

  fn run_pre_start(&mut self, stage_id: usize) -> Result<(), StreamError> {
    let hook = self.stages[stage_id].take_pre_start();
    let (handler, parts) = self.stages[stage_id].split_in_out_handler_and_parts_mut();
    if handler.is_none() && hook.is_none() {
      return Ok(());
    }
    let mut cx = stage_context!(self, parts);
    let outcome = StreamError::catching(|| {
      handler.map_or(Ok(()), |handler| handler.pre_start(&mut cx))?;
      hook.map_or(Ok(()), |hook| hook(&mut cx))
    });
    outcome.unwrap_or_else(Err)
  }

  /// Runs `action` outside [`execute`](Self::execute), so it catches its own panic.
  fn run_stage_action(
    &mut self,
    stage_id: usize,
    action: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>,
  ) -> Result<(), StreamError> {
    let parts = self.stages[stage_id].split_parts_mut();
    let mut cx = stage_context!(self, parts);
    let outcome = StreamError::catching(|| action(&mut cx));
    outcome.unwrap_or_else(Err)
  }

  /// Logs a failure outside the port events: always one of `preStart` and `postStop`, and never one
  /// of an async callback (`GraphInterpreter.scala:369,597-604,866`).
  fn log_failure(&self, moment: StagePanicMoment, stage_id: usize, error: &StreamError) {
    if self.panic_verdict(moment, Some(stage_id), true) == StagePanicVerdict::LogAndFail {
      let moment = if moment == StagePanicMoment::PreStart { StageMoment::Starting } else { StageMoment::Stopping };
      self.error_log.report(moment, &self.stages[stage_id].log_name(), LogLevel::Error, error);
    }
  }

  /// Logs the error of a port event at the stage's `onFailure` level and fails the stage
  /// (`reportStageError`, `GraphInterpreter.scala:454-485`).
  fn report_stage_error(&mut self, stage_id: usize, error: StreamError) {
    let stage = &self.stages[stage_id];
    let level = stage.error_log_level(self.stage_errors_default_log_level);
    self.error_log.report(StageMoment::Running, &stage.log_name(), level, &error);
    self.fail_active_stage(stage_id, error);
  }

  /// Finalizes a stage and logs the failure of its `postStop` (`finalizeStage`,
  /// `GraphInterpreter.scala:860-868`).
  ///
  /// The stage first loses its place as the active stage. Pekko resets that name in `releaseStage` (`:821`), but
  /// here the destructor of a handler can panic before [`release_stage`](Self::release_stage) runs. No `postStop`
  /// can read the name.
  fn finalize_stage(&mut self, stage_id: usize) {
    if self.active_stage == Some(stage_id) {
      self.active_stage = None;
    }
    if let Err(error) = self.stages[stage_id].finalize() {
      self.log_failure(StagePanicMoment::PostStop, stage_id, &error);
    }
  }

  // Fails the stage and aborts chasing, re-enqueuing chased slots.
  fn fail_active_stage(&mut self, stage_id: usize, error: StreamError) {
    let parts = self.stages[stage_id].split_parts_mut();
    let mut cx = stage_context!(self, parts);
    cx.fail_stage(error);
    self.chase_budget = self.chase_budget.abort();
    if let Some(conn_id) = self.chased_push.take() {
      self.connections[conn_id].set_chased_push(false);
      self.enqueue_raw(conn_id);
    }
    if let Some(conn_id) = self.chased_pull.take() {
      self.connections[conn_id].set_chased_pull(false);
      self.enqueue_raw(conn_id);
    }
  }

  fn record_stage_closed_port(&mut self, stage_id: usize) {
    let (next, trigger) = self.stages[stage_id].shutdown_counter().complete_connection();
    *self.stages[stage_id].shutdown_mut() = next;
    if trigger {
      self.pending_finalizations += 1;
    }
  }

  /// Releases the connections of a finalized stage (`releaseStage`, `GraphInterpreter.scala:801-823`).
  fn release_stage(&mut self, stage_id: usize) {
    let in_len = self.stages[stage_id].in_connections().len();
    for i in 0..in_len {
      let conn_id = self.stages[stage_id].in_connections()[i];
      self.connections[conn_id].release_stage_owner(stage_id);
    }
    let out_len = self.stages[stage_id].out_connections().len();
    for i in 0..out_len {
      let conn_id = self.stages[stage_id].out_connections()[i];
      self.connections[conn_id].release_stage_owner(stage_id);
    }
  }

  fn after_stage_has_run(&mut self, stage_id: usize) {
    if self.stages[stage_id].is_started()
      && !self.stages[stage_id].is_finalized()
      && self.stages[stage_id].shutdown_counter().is_completed()
    {
      if self.pending_finalizations > 0 {
        self.pending_finalizations -= 1;
      }
      self.finalize_stage(stage_id);
      self.running_stages = self.running_stages.saturating_sub(1);
      self.release_stage(stage_id);
      self.discard_async_inputs(stage_id);
    }
    while self.pending_finalizations > 0 {
      self.pending_finalizations = 0;
      for idx in 0..self.initialized_stages {
        if self.stages[idx].is_started()
          && !self.stages[idx].is_finalized()
          && self.stages[idx].shutdown_counter().is_completed()
        {
          self.finalize_stage(idx);
          self.running_stages = self.running_stages.saturating_sub(1);
          self.release_stage(idx);
          self.discard_async_inputs(idx);
        }
      }
    }
    if self.is_completed() {
      self.release_supervisor_abort();
      self.output_boundaries.clear();
      self.sub_fusing_materializer = None;
    }
  }
}

impl Drop for GraphInterpreter {
  fn drop(&mut self) {
    self.release_supervisor_abort();
  }
}
