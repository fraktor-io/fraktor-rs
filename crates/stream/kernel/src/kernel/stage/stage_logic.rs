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

//! Type-erased stage logic owned by `GraphInterpreter` (`GraphStageLogic`).

use alloc::{borrow::Cow, boxed::Box, format, string::String, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, logging::LogLevel, FunctionRef};
use fraktor_stream_domain::lifecycle::{EmittingLifecycleState, ShutdownCounter};

use super::{
  callback::{AsyncCallback, CallbackHandler, StageAsync, StageSharedEnv, SubstreamPort},
  deferred_cancel::DeferredCancel,
  AsyncBinding, CancellationStrategy, EmitQueue, InHandler, InOutHandler, InletHandler, OutHandler, OutletHandler,
  PortSlots, Reading, StageContext,
};
use crate::kernel::{
  attributes::{Attributes, LogLevelsAttribute, NameAttribute},
  error::StreamError,
  io::IllegalStateError,
  shape::{InletId, OutletId},
  stage_actor::{StageActor, StageActorReceive, StreamSupervisor},
  supervision::SupervisionDecider,
  sync::Arc,
};

type PreStartHook = Box<dyn FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send>;
type PostStopHook = Box<dyn FnOnce() -> Result<(), StreamError> + Send>;
pub(crate) type BoundaryAbortHook = Box<dyn FnOnce(StreamError) -> Result<(), StreamError> + Send>;
pub(crate) type BoundaryFlushHook = Box<dyn Fn() + Send + Sync>;
pub(crate) type InputAbortHook = Box<dyn FnOnce(&mut StageContext<'_>, StreamError) -> Result<(), StreamError> + Send>;
pub(crate) type StagePartsMut<'a> = (
  &'a [usize],
  &'a [usize],
  &'a mut ShutdownCounter,
  &'a mut [EmittingLifecycleState],
  &'a mut [EmitQueue],
  &'a mut [Option<Box<dyn Reading>>],
  CancellationStrategy,
  &'a mut Vec<DeferredCancel>,
  &'a mut StageAsync,
);

/// The handlers of a stage, borrowed apart from the rest of it.
struct StageHandlersMut<'a> {
  in_out: Option<&'a mut (dyn InOutHandler + 'static)>,
  inlets: &'a mut [Option<Box<dyn InHandler>>],
  outlets: &'a mut [Option<Box<dyn OutHandler>>],
}

/// Holds handlers, connection indices, deferred emit queues, and lifecycle state for one stage.
pub struct StageLogic {
  label: Option<Cow<'static, str>>,
  /// Whether `set_attributes` was called on this stage.
  has_attributes: bool,
  /// The `onFailure` level of the stage's `LogLevels` attribute, or `None` when none was set.
  on_failure_level: Option<LogLevel>,
  attribute_name: Option<String>,
  in_connections: PortSlots<usize>,
  out_connections: PortSlots<usize>,
  in_handlers: PortSlots<Option<Box<dyn InHandler>>>,
  out_handlers: PortSlots<Option<Box<dyn OutHandler>>>,
  in_out_handler: Option<Box<dyn InOutHandler>>,
  /// Whether a panic of `on_push` can only come from a supervised function whose decider stops.
  silent_stop_on_push: bool,
  /// The same for `on_pull`.
  silent_stop_on_pull: bool,
  emitting: PortSlots<EmittingLifecycleState>,
  emissions: PortSlots<EmitQueue>,
  /// The readings that suspend the handlers of their inlets.
  readings: PortSlots<Option<Box<dyn Reading>>>,
  shutdown: ShutdownCounter,
  supervision_decider: SupervisionDecider,
  cancellation_strategy: CancellationStrategy,
  deferred_cancels: Vec<DeferredCancel>,
  async_parts: StageAsync,
  started: bool,
  finalized: bool,
  pre_start_count: usize,
  post_stop_count: usize,
  post_stop_error_seen: bool,
  on_pre_start: Option<PreStartHook>,
  on_post_stop: Option<PostStopHook>,
  on_boundary_abort: Option<BoundaryAbortHook>,
  on_boundary_flush: Option<BoundaryFlushHook>,
  on_input_abort: Option<InputAbortHook>,
}

impl StageLogic {
  /// The label of a stage that nobody has labelled.
  pub(crate) const UNNAMED: &'static str = "stage";

  /// Creates a stage logic with `in_connections` and `out_connections`.
  #[must_use]
  pub fn new(in_connections: Vec<usize>, out_connections: Vec<usize>) -> Self {
    let (inlets, outlets) = (in_connections.len(), out_connections.len());
    let total_ports = (inlets + outlets) as u32;
    Self {
      label: None,
      has_attributes: false,
      on_failure_level: None,
      attribute_name: None,
      in_connections: PortSlots::from_vec(in_connections),
      out_connections: PortSlots::from_vec(out_connections),
      in_handlers: PortSlots::from_fn(inlets, |_| None),
      out_handlers: PortSlots::from_fn(outlets, |_| None),
      in_out_handler: None,
      silent_stop_on_push: false,
      silent_stop_on_pull: false,
      emitting: PortSlots::from_fn(outlets, |_| EmittingLifecycleState::new()),
      emissions: PortSlots::from_fn(outlets, |_| EmitQueue::default()),
      readings: PortSlots::from_fn(inlets, |_| None),
      shutdown: ShutdownCounter::new(total_ports),
      supervision_decider: SupervisionDecider::stopping(),
      cancellation_strategy: CancellationStrategy::PropagateFailure,
      deferred_cancels: Vec::new(),
      async_parts: StageAsync::new(),
      started: false,
      finalized: false,
      pre_start_count: 0,
      post_stop_count: 0,
      post_stop_error_seen: false,
      on_pre_start: None,
      on_post_stop: None,
      on_boundary_abort: None,
      on_boundary_flush: None,
      on_input_abort: None,
    }
  }

  /// Refuses to push, because a stage that is being created is not connected yet (`GraphStageLogic.interpreter`,
  /// `GraphStage.scala:618-622`). A running stage pushes with [`StageContext::push`].
  ///
  /// # Errors
  ///
  /// Always returns an [`IllegalStateError`].
  pub fn push<T>(&mut self, _outlet: OutletId, _element: T) -> Result<(), StreamError> {
    Err(Self::not_yet_initialized())
  }

  /// Refuses to pull, for the reason that [`push`](Self::push) has. A running stage pulls with
  /// [`StageContext::pull`].
  ///
  /// # Errors
  ///
  /// Always returns an [`IllegalStateError`].
  pub fn pull(&mut self, _inlet: InletId) -> Result<(), StreamError> {
    Err(Self::not_yet_initialized())
  }

  fn not_yet_initialized() -> StreamError {
    StreamError::from_error(IllegalStateError::new(
      "not yet initialized: only setHandler is allowed in GraphStageLogic constructor. To access materializer use \
       Source/Flow/Sink.fromMaterializer factory",
    ))
  }

  /// Creates an async callback through which code outside the stage hands `T` values to
  /// `handler`, which runs inside this stage (`getAsyncCallback`, `GraphStage.scala:1433-1530`).
  ///
  /// The interpreter starts the callback before the stage's `preStart` and stops it after its
  /// `postStop`: values invoked before the start are delivered first, in order, and values
  /// invoked after the stop are dropped without running `handler`.
  pub fn async_callback<T: Send + 'static>(
    &mut self,
    handler: impl FnMut(&mut StageContext<'_>, T) -> Result<(), StreamError> + Send + 'static,
  ) -> AsyncCallback<T> {
    self.async_parts.callback(Box::new(handler))
  }

  /// Creates a substream port while the stage is materialized, as the constructor of a `GraphStageLogic` does. What
  /// its source or sink sends before the stage starts waits for the start.
  pub(crate) fn substream<T, P>(&mut self, handler: CallbackHandler<T>, port: impl FnOnce(AsyncCallback<T>) -> P) -> P
  where
    T: Send + 'static,
    P: SubstreamPort + Clone + 'static,
  {
    self.async_parts.substream(handler, port)
  }

  /// Names the stage actor this stage creates (`stageActorName`); the empty default makes the
  /// supervisor generate one.
  pub fn set_stage_actor_name(&mut self, name: impl Into<String>) {
    self.async_parts.set_stage_actor_name(name.into());
  }

  /// Creates the stage actor while the stage is materialized, before it starts
  /// (`getEagerStageActor(eagerMaterializer)`); messages wait until the stage starts.
  ///
  /// # Errors
  ///
  /// Returns an error when the stage actor cannot be registered.
  pub fn eager_stage_actor(
    &mut self,
    supervisor: &StreamSupervisor,
    receive: StageActorReceive,
  ) -> Result<ActorRef, StreamError> {
    self.async_parts.get_stage_actor(Some(supervisor), receive, true)
  }

  /// Keeps `function_ref`, registered on `supervisor`'s cell, until the stage stops or is dropped,
  /// then removes it (`postStop` / `afterPostStop`).
  pub(crate) fn own_function_ref(&mut self, supervisor: &StreamSupervisor, function_ref: FunctionRef) {
    self.async_parts.own_function_ref(supervisor, function_ref);
  }

  /// Stops `actor`, an actor this stage spawned, once the stage stops or is dropped: it is sent
  /// `PoisonPill` after `postStop`, so it handles every message the stage sent it first.
  pub fn own_actor(&mut self, actor: ActorRef) {
    self.async_parts.own_actor(actor);
  }

  /// Returns the stage actor, once created.
  #[must_use]
  pub(crate) fn stage_actor(&self) -> Option<&StageActor> {
    self.async_parts.stage_actor()
  }

  pub(crate) fn bind_async(&mut self, binding: AsyncBinding, shared_env: Option<Arc<StageSharedEnv>>) {
    self.async_parts.bind(binding, shared_env);
  }

  /// Sets a diagnostic label for snapshots and logs (`GraphInterpreter.scala:948`).
  pub fn set_label(&mut self, label: impl Into<String>) {
    self.label = Some(Cow::Owned(label.into()));
  }

  /// Like [`set_label`](Self::set_label), for a label that needs no copy.
  pub(crate) fn set_static_label(&mut self, label: &'static str) {
    self.label = Some(Cow::Borrowed(label));
  }

  /// Sets the effective attributes of this stage: the inherited ones and the stage's own
  /// (`GraphStageLogic.attributes`). The [`CancellationStrategy`], the level at which an error of
  /// the stage is logged and the name in that log come from them.
  ///
  /// The attributes themselves are not kept, because a supervision decider among them may hold
  /// resources that must go when the stage stops, before the failure of its `postStop` is logged.
  ///
  /// A stage with attributes of its own calls this. For any other stage the materializer sets the
  /// attributes that the stage inherits.
  pub fn set_attributes(&mut self, effective: &Attributes) {
    self.has_attributes = true;
    self.cancellation_strategy = effective.effective_cancellation_strategy();
    self.on_failure_level = effective.get::<LogLevelsAttribute>().map(LogLevelsAttribute::on_failure);
    self.attribute_name = effective.get::<NameAttribute>().map(|name| String::from(name.name()));
  }

  /// Fills in what a stage of type `stage_type` left unset when it was created with `inherited`.
  /// The innermost wrapper of a stage comes first and has the most specific attributes.
  pub(crate) fn complete_with(&mut self, stage_type: &'static str, inherited: &Attributes) {
    if !self.has_attributes {
      self.set_attributes(inherited);
    }
    if self.label.is_none() {
      self.set_static_label(stage_type);
    }
  }

  /// The level at which an error of this stage is logged; without a `LogLevels` attribute it falls
  /// back to `default_level` (`pekko.stream.materializer.stage-errors-default-log-level`).
  pub(crate) fn error_log_level(&self, default_level: LogLevel) -> LogLevel {
    self.on_failure_level.unwrap_or(default_level)
  }

  /// The stage in a log: the label, which stands for the class name, and the most specific name of
  /// the attributes (`GraphStageLogic.toString`, `GraphStage.scala:1870-1880`).
  pub(crate) fn log_name(&self) -> String {
    Self::name_of(self.label.as_deref(), self.attribute_name.as_deref())
  }

  fn name_of(label: Option<&str>, attribute_name: Option<&str>) -> String {
    let label = label.unwrap_or(Self::UNNAMED);
    attribute_name.map_or_else(|| String::from(label), |name| format!("{label}-{name}"))
  }

  /// Returns the diagnostic label of this stage: the one it set, or else the name of its type.
  #[must_use]
  pub fn label(&self) -> &str {
    self.label.as_deref().unwrap_or(Self::UNNAMED)
  }

  /// Sets the [`SupervisionDecider`] for this stage.
  pub fn set_supervision_decider(&mut self, decider: SupervisionDecider) {
    self.supervision_decider = decider;
  }

  /// Returns the stage's [`SupervisionDecider`].
  #[must_use]
  pub fn supervision_decider(&self) -> &SupervisionDecider {
    &self.supervision_decider
  }

  /// Returns the [`CancellationStrategy`] applied when this stage cancels or is cancelled
  /// (`Attributes.CancellationStrategy`).
  #[must_use]
  pub const fn cancellation_strategy(&self) -> CancellationStrategy {
    self.cancellation_strategy
  }

  /// Returns `true` while an `AfterDelay` cancellation waits for its timer
  /// (`GraphStage.scala:775-789`).
  #[must_use]
  pub fn has_pending_cancellation_timer(&self) -> bool {
    self.deferred_cancels.iter().any(DeferredCancel::is_pending)
  }

  /// Returns the inlets whose `AfterDelay` cancellation waits for its own timer.
  #[must_use]
  pub fn pending_cancellation_inlets(&self) -> Vec<InletId> {
    self.deferred_cancels.iter().filter(|d| d.is_pending()).map(|d| InletId::new(d.inlet())).collect()
  }

  #[inline]
  pub(crate) fn is_inlet_cancel_deferred(&self, index: usize) -> bool {
    self.deferred_cancels.iter().any(|d| d.inlet() == index && d.is_pending())
  }

  pub(crate) fn mark_deferred_inlet_terminated(&mut self, index: usize) {
    for deferred in self.deferred_cancels.iter_mut().filter(|d| d.inlet() == index) {
      deferred.mark_terminated();
    }
  }

  /// Installs an [`InHandler`] on inlet `index`.
  pub fn set_in_handler(&mut self, index: usize, handler: Box<dyn InHandler>) {
    self.in_handlers[index] = Some(handler);
  }

  /// Installs an [`OutHandler`] on outlet `index`.
  pub fn set_out_handler(&mut self, index: usize, handler: Box<dyn OutHandler>) {
    self.out_handlers[index] = Some(handler);
  }

  /// Installs one handler for both ports of a stage with one inlet and one outlet
  /// (`setHandlers(in, out, handler)`, `GraphStage.scala:694-697`).
  ///
  /// The stage owns `handler`, runs its `pre_start` and `post_stop`, and passes the events of both
  /// ports to it. Such a stage installs no handler for a single port.
  pub fn set_in_out_handler(&mut self, handler: Box<dyn InOutHandler>) {
    debug_assert!(self.in_connections.len() == 1 && self.out_connections.len() == 1);
    self.in_out_handler = Some(handler);
  }

  /// Makes a panic of `on_push` fail the stage without a log, as Pekko does for a supervised
  /// function under `Supervision.Stop` (`Ops.scala:73-81`).
  ///
  /// Only a stage whose `on_push` calls such a function outside `StreamError::catching`, with a
  /// decider that [always stops](SupervisionDecider::is_stopping), sets this.
  pub(crate) fn set_silent_stop_on_push(&mut self, silent: bool) {
    self.silent_stop_on_push = silent;
  }

  /// Like [`set_silent_stop_on_push`](Self::set_silent_stop_on_push), for `on_pull`
  /// (`IteratorSource.scala:44-86`).
  pub(crate) fn set_silent_stop_on_pull(&mut self, silent: bool) {
    self.silent_stop_on_pull = silent;
  }

  pub(crate) const fn silent_stop_on_push(&self) -> bool {
    self.silent_stop_on_push
  }

  pub(crate) const fn silent_stop_on_pull(&self) -> bool {
    self.silent_stop_on_pull
  }

  /// Returns whether inlet `index` currently has an installed handler.
  #[must_use]
  pub fn has_in_handler(&self, index: usize) -> bool {
    (index == 0 && self.in_out_handler.is_some()) || self.in_handlers.get(index).is_some_and(Option::is_some)
  }

  /// Returns whether outlet `index` currently has an installed handler.
  #[must_use]
  pub fn has_out_handler(&self, index: usize) -> bool {
    (index == 0 && self.in_out_handler.is_some()) || self.out_handlers.get(index).is_some_and(Option::is_some)
  }

  /// Returns the number of the first port without a handler, which counts the inlets and then the outlets
  /// (`handlers.indexWhere(_ eq null)`, `PhasedFusingActorMaterializer.scala:874`).
  pub(crate) fn first_missing_handler(&self) -> usize {
    let inlets = self.in_connections.len();
    (0..inlets).find(|&index| !self.has_in_handler(index)).unwrap_or_else(|| {
      let handled = (0..self.out_connections.len()).take_while(|&index| self.has_out_handler(index)).count();
      inlets + handled
    })
  }

  /// Registers a `preStart` hook executed once when the interpreter initializes.
  pub fn set_pre_start(
    &mut self,
    hook: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError> + Send + 'static,
  ) {
    self.on_pre_start = Some(Box::new(hook));
  }

  /// Registers an infallible `postStop` hook executed once when the stage finalizes.
  pub fn set_post_stop(&mut self, hook: impl FnOnce() + Send + 'static) {
    self.on_post_stop = Some(Box::new(move || {
      hook();
      Ok(())
    }));
  }

  /// Registers a fallible `postStop` hook (`GraphInterpreter.scala:860-868`).
  pub fn set_post_stop_fallible(&mut self, hook: impl FnOnce() -> Result<(), StreamError> + Send + 'static) {
    self.on_post_stop = Some(Box::new(hook));
  }

  /// Registers an abrupt-termination handler for an output boundary stage
  /// (`GraphInterpreterShell.tryAbort`, `ActorGraphInterpreter.scala:887-942`).
  ///
  /// Invoked directly when the interpreter aborts while this stage has not finalized, bypassing
  /// internal connections; dropped without running when the stage finalizes normally.
  /// Report callback failures through the result so the interpreter can abort the remaining boundaries.
  pub fn set_boundary_abort(&mut self, hook: impl FnOnce(StreamError) -> Result<(), StreamError> + Send + 'static) {
    self.on_boundary_abort = Some(Box::new(hook));
  }

  /// Registers a sender-side batch flush hook for an output boundary stage
  /// (`GraphInterpreterShell.flushOutputs`, `ActorGraphInterpreter.scala:878-885`).
  pub(crate) fn set_boundary_flush(&mut self, hook: impl Fn() + Send + Sync + 'static) {
    self.on_boundary_flush = Some(Box::new(hook));
  }

  /// Invokes this stage's output boundary flush hook, if any (`flushBatch`).
  pub(crate) fn flush_boundary(&self) {
    if let Some(hook) = &self.on_boundary_flush {
      hook();
    }
  }

  /// Returns whether this stage is an output boundary with a batch to flush.
  pub(crate) const fn has_boundary_flush(&self) -> bool {
    self.on_boundary_flush.is_some()
  }

  /// Registers the abrupt-termination handler of an input boundary stage
  /// (`BatchingActorInputBoundary.onInternalError`, `ActorGraphInterpreter.scala:267-272`).
  ///
  /// When the interpreter aborts, it runs `hook` on every started stage that has not stopped, and
  /// then lets the stages handle the failure that the hook sends downstream. It is dropped without
  /// running when the stage stops first.
  pub fn set_input_abort(
    &mut self,
    hook: impl FnOnce(&mut StageContext<'_>, StreamError) -> Result<(), StreamError> + Send + 'static,
  ) {
    self.on_input_abort = Some(Box::new(hook));
  }

  /// Returns whether `preStart` has run.
  #[must_use]
  pub const fn is_started(&self) -> bool {
    self.started
  }

  /// Returns whether `postStop` has run and the stage is finalized.
  #[must_use]
  pub const fn is_finalized(&self) -> bool {
    self.finalized
  }

  /// Returns the number of times `preStart` ran (0 or 1).
  #[must_use]
  pub const fn pre_start_count(&self) -> usize {
    self.pre_start_count
  }

  /// Returns the number of times `postStop` ran (0 or 1).
  #[must_use]
  pub const fn post_stop_count(&self) -> usize {
    self.post_stop_count
  }

  /// Returns whether an error or a panic of `postStop`, or of the destructor of a value that this stage held, was
  /// caught and isolated. A panic of an element that was left in a connection is only logged.
  #[must_use]
  pub const fn post_stop_error_seen(&self) -> bool {
    self.post_stop_error_seen
  }

  /// Returns the current [`ShutdownCounter`].
  #[must_use]
  pub const fn shutdown_counter(&self) -> ShutdownCounter {
    self.shutdown
  }

  /// Returns the [`EmittingLifecycleState`] for outlet `index`.
  #[must_use]
  pub fn emitting_state(&self, index: usize) -> EmittingLifecycleState {
    self.emitting[index]
  }

  pub(crate) fn in_connections(&self) -> &[usize] {
    &self.in_connections
  }

  pub(crate) fn out_connections(&self) -> &[usize] {
    &self.out_connections
  }

  pub(crate) fn split_parts_mut(&mut self) -> StagePartsMut<'_> {
    self.split_handlers_and_parts_mut().1
  }

  /// Borrows the handler of inlet `index` beside the parts that its context changes.
  ///
  /// The handler stays in the stage, so the stage can still run its `post_stop` after a panic
  /// unwound out of it.
  pub(crate) fn split_in_handler_and_parts_mut(
    &mut self,
    index: usize,
  ) -> Option<(InletHandler<'_>, StagePartsMut<'_>)> {
    let (handlers, parts) = self.split_handlers_and_parts_mut();
    let handler = match handlers.in_out {
      | Some(handler) if index == 0 => InletHandler::Both(handler),
      | _ => InletHandler::Own(handlers.inlets[index].as_deref_mut()?),
    };
    Some((handler, parts))
  }

  /// Like [`split_in_handler_and_parts_mut`](Self::split_in_handler_and_parts_mut), for outlet `index`.
  pub(crate) fn split_out_handler_and_parts_mut(
    &mut self,
    index: usize,
  ) -> Option<(OutletHandler<'_>, StagePartsMut<'_>)> {
    let (handlers, parts) = self.split_handlers_and_parts_mut();
    let handler = match handlers.in_out {
      | Some(handler) if index == 0 => OutletHandler::Both(handler),
      | _ => OutletHandler::Own(handlers.outlets[index].as_deref_mut()?),
    };
    Some((handler, parts))
  }

  /// Borrows the handler of both ports, if the stage has one, beside the parts that its context changes.
  pub(crate) fn split_in_out_handler_and_parts_mut(
    &mut self,
  ) -> (Option<&mut (dyn InOutHandler + 'static)>, StagePartsMut<'_>) {
    let (handlers, parts) = self.split_handlers_and_parts_mut();
    (handlers.in_out, parts)
  }

  #[inline]
  fn split_handlers_and_parts_mut(&mut self) -> (StageHandlersMut<'_>, StagePartsMut<'_>) {
    let handlers = StageHandlersMut {
      in_out: self.in_out_handler.as_deref_mut(),
      inlets: &mut self.in_handlers,
      outlets: &mut self.out_handlers,
    };
    let parts = (
      &*self.in_connections,
      &*self.out_connections,
      &mut self.shutdown,
      &mut *self.emitting,
      &mut *self.emissions,
      &mut *self.readings,
      self.cancellation_strategy,
      &mut self.deferred_cancels,
      &mut self.async_parts,
    );
    (handlers, parts)
  }

  pub(crate) fn shutdown_mut(&mut self) -> &mut ShutdownCounter {
    &mut self.shutdown
  }

  pub(crate) fn has_pending_emit(&self, out_idx: usize) -> bool {
    !self.emissions[out_idx].is_empty()
  }

  /// Whether a reading has taken the place of the handler of inlet `in_idx`.
  pub(crate) fn is_reading(&self, in_idx: usize) -> bool {
    self.readings[in_idx].is_some()
  }

  pub(crate) fn take_pre_start(&mut self) -> Option<PreStartHook> {
    self.on_pre_start.take()
  }

  pub(crate) fn take_boundary_abort(&mut self) -> Option<BoundaryAbortHook> {
    if self.finalized {
      return None;
    }
    self.on_boundary_abort.take()
  }

  pub(crate) fn take_input_abort(&mut self) -> Option<InputAbortHook> {
    self.on_input_abort.take()
  }

  pub(crate) fn mark_started(&mut self) {
    self.started = true;
    self.pre_start_count += 1;
  }

  /// Runs `postStop` once if every port is closed, releases the stage, and returns the first failure.
  pub(crate) fn finalize(&mut self) -> Result<(), StreamError> {
    if self.started && !self.finalized && self.shutdown.is_completed() {
      return self.run_post_stop_and_release();
    }
    Ok(())
  }

  /// Runs `postStop` once whatever the ports are, releases the stage, and returns the first failure.
  pub(crate) fn force_finalize(&mut self) -> Result<(), StreamError> {
    if self.started && !self.finalized {
      return self.run_post_stop_and_release();
    }
    let mut outcome = Ok(());
    if !self.started {
      self.release_resources(&mut outcome);
    }
    outcome
  }

  fn run_post_stop_and_release(&mut self) -> Result<(), StreamError> {
    self.finalized = true;
    self.post_stop_count += 1;
    let mut outcome =
      self.in_out_handler.as_mut().map_or(Ok(()), |h| StreamError::catching(|| h.post_stop()).unwrap_or_else(Err));
    let hook = self.on_post_stop.take().map_or(Ok(()), |hook| StreamError::catching(hook).unwrap_or_else(Err));
    StreamError::keep_first(&mut outcome, hook);
    self.release_resources(&mut outcome);
    self.post_stop_error_seen = outcome.is_err();
    outcome
  }

  /// Releases the handlers and everything else that the user gave the stage (`releaseStage`,
  /// `GraphInterpreter.scala:801-812`).
  ///
  /// Pekko only clears references there. Here a destructor of the user runs, and one that panics keeps nothing
  /// else in the stage. `outcome` gets its panic, a failure of the end of the stage like one of `postStop`.
  pub(crate) fn release_resources(&mut self, outcome: &mut Result<(), StreamError>) {
    StreamError::release_each(outcome, self.on_pre_start.take());
    StreamError::release_each(outcome, self.on_post_stop.take());
    StreamError::release_each(outcome, self.on_boundary_abort.take());
    StreamError::release_each(outcome, self.on_input_abort.take());
    if !self.supervision_decider.is_stopping() {
      let decider = mem::take(&mut self.supervision_decider);
      StreamError::release(outcome, || drop(decider));
    }
    StreamError::release_each(outcome, self.in_out_handler.take());
    StreamError::release_each(outcome, self.in_handlers.iter_mut().filter_map(Option::take));
    StreamError::release_each(outcome, self.out_handlers.iter_mut().filter_map(Option::take));
    self.emissions.iter_mut().for_each(|emissions| emissions.clear(outcome));
    for reading in self.readings.iter_mut().filter_map(Option::take) {
      reading.release(outcome);
    }
    StreamError::release_each(outcome, self.deferred_cancels.drain(..));
    let (label, attribute_name) = (self.label.as_deref(), self.attribute_name.as_deref());
    self.async_parts.close(|| Self::name_of(label, attribute_name), outcome);
  }
}
