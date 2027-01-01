// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The typed view of an erased context.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  fmt,
  marker::PhantomData,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use fraktor_actor_kernel::kernel::message::Message;

use crate::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  behavior::{error::BehaviorProtocolError, Behavior},
  context::{
    ActorContext, AskRequest, ChildBehavior, EffectorScope, ErasedMessageAdapter, PipeToSelfRequest,
    ScheduleOncePayload,
  },
  internal::{
    adapter::{carried::CarriedMessage, ErasedWatchMessage},
    context::erased::{ErasedActorContext, ErasedTimerSchedulerView},
  },
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};

use crate::internal::supervision::SupervisorSignal;
use crate::internal::timer::TimerSchedulerImpl;
/// Re-wraps a nested `Behavior<U>` into an outer intercepted behavior erased as `Box<dyn Any + Send>`.
use alloc::vec;
#[doc(hidden)]
pub type RewrapBehaviorFn<'a, U> = &'a dyn Fn(&Behavior<U>) -> Box<dyn Any + Send>;

/// Shows an [`ErasedActorContext`] to a behavior of `U` as its
/// [`ActorContext`].
pub(crate) struct ErasedContextView<'a, U: 'static> {
  erased: &'a mut dyn ErasedActorContext,
  fallback_current: Option<&'a Behavior<U>>,
  rewrap_on_failure: Option<RewrapBehaviorFn<'a, U>>,
  heterogeneous_boundary: bool,
  depth: usize,
  _message: PhantomData<fn(U)>,
}

impl<'a, U: 'static> ErasedContextView<'a, U> {
  /// Shows `erased` as the context of a behavior of `U`.
  pub(crate) fn new(erased: &'a mut dyn ErasedActorContext) -> Self {
    let heterogeneous_boundary = erased.has_heterogeneous_boundary();
    let depth = erased.nesting_depth();
    Self {
      erased,
      fallback_current: None,
      rewrap_on_failure: None,
      heterogeneous_boundary,
      depth,
      _message: PhantomData,
    }
  }

  /// Shows `erased` as the context of a nested behavior `current` of `U`
  /// inside an interceptor that can re-wrap `Behavior<U>` into its outer type.
  ///
  /// `crossed_heterogeneous` is `true` when this interceptor changes the
  /// message type (`O != I`), preventing an inner `current_behavior()` call
  /// from returning an outer root behavior across a `String -> i32 -> String`
  /// stack.
  pub(crate) fn with_nested(
    erased: &'a mut dyn ErasedActorContext,
    current: &'a Behavior<U>,
    rewrap_on_failure: Option<RewrapBehaviorFn<'a, U>>,
    crossed_heterogeneous: bool,
  ) -> Self {
    let heterogeneous_boundary = erased.has_heterogeneous_boundary() || crossed_heterogeneous;
    let depth = erased.nesting_depth() + 1;
    Self {
      erased,
      fallback_current: Some(current),
      rewrap_on_failure,
      heterogeneous_boundary,
      depth,
      _message: PhantomData,
    }
  }

  /// Shows `erased` as the context of `current`, at the same nesting depth.
  ///
  /// `current` hides the behavior that the actor runs, from this view and from the views inside it.
  pub(crate) fn with_current(erased: &'a mut dyn ErasedActorContext, current: &'a Behavior<U>) -> Self {
    Self { fallback_current: Some(current), heterogeneous_boundary: true, ..Self::new(erased) }
  }

  /// Erases `message` into `Box<dyn Any + Send>` without double-boxing when
  /// `M` is already `Box<dyn Any + Send>`.
  pub(crate) fn erase_message<M: Send + 'static>(message: M) -> Box<dyn Any + Send> {
    let boxed: Box<dyn Any + Send> = Box::new(message);
    match boxed.downcast::<Box<dyn Any + Send>>() {
      | Ok(inner) => *inner,
      | Err(boxed) => boxed,
    }
  }
}

impl<U: Send + 'static> ErasedContextView<'_, U> {
  /// Hands `message`, which an interceptor whose outer type is `O` does not
  /// intercept, to the behavior `nested` that interceptor wraps.
  ///
  /// Mirrors the `receiveTarget.apply` branch of `InterceptorImpl.receive`
  /// for a message whose class is not the interceptor's
  /// `interceptMessageClass`.
  ///
  /// # Errors
  ///
  /// Returns the [`ActorError`] `nested` fails with, or
  /// [`BehaviorProtocolError::MissingErasedContext`] when the interceptor
  /// changes the message type and `ctx` has no erased view.
  pub(crate) fn deliver_bypassed<O: Send + 'static>(
    ctx: &mut dyn ActorContext<O>,
    nested: &Behavior<U>,
    rewrap: Option<RewrapBehaviorFn<'_, U>>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<U>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<U>::with_nested(erased, nested, rewrap, TypeId::of::<O>() != TypeId::of::<U>());
      return nested.interpret_any_message(&mut view, message);
    }
    if TypeId::of::<O>() == TypeId::of::<U>() {
      let same_typed: Behavior<O> =
        *(Box::new(nested.clone()) as Box<dyn Any>).downcast::<Behavior<O>>().expect("O equals I");
      let next = same_typed.interpret_any_message(ctx, message)?;
      return Ok(*(Box::new(next) as Box<dyn Any>).downcast::<Behavior<U>>().expect("O equals I"));
    }
    Err(BehaviorProtocolError::MissingErasedContext.into())
  }
}

impl<U: Send + 'static> ActorContext<U> for ErasedContextView<'_, U> {
  fn self_ref(&self) -> ActorRef<U> {
    if !self.heterogeneous_boundary && self.erased.self_message_type() == Some(TypeId::of::<U>()) {
      self.erased.self_ref().typed_child()
    } else {
      self.erased.self_ref().typed()
    }
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.erased.system()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.erased.execution_context()
  }

  /// # Panics
  ///
  /// Always panics: a child that starts runs no behavior yet.
  fn current_behavior(&self) -> Behavior<U> {
    if !self.heterogeneous_boundary {
      if let Some(boxed) = self.erased.current_behavior_erased() {
        if let Ok(behavior) = boxed.downcast::<Behavior<U>>() {
          return *behavior;
        }
      }
    }
    if let Some(fallback) = self.fallback_current {
      return fallback.clone();
    }
    if let Some(boxed) = self.erased.current_behavior_erased() {
      if let Ok(behavior) = boxed.downcast::<Behavior<U>>() {
        return *behavior;
      }
    }
    panic!("the child {} runs no behavior while it starts", self.erased.self_ref().path())
  }

  fn on_unhandled(&mut self, message: U) {
    self.erased.on_unhandled(Box::new(message));
  }

  fn on_unhandled_empty(&mut self) {
    self.erased.on_unhandled_empty();
  }

  fn send_to_dead_letters(&mut self, message: U) {
    self.erased.send_to_dead_letters(Box::new(message));
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.erased.children()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.erased.child(name)
  }

  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.erased.spawn_child(behavior, name, props)
  }

  fn classic_actor_of(
    &mut self,
    props: ClassicProps,
    name: Option<&str>,
  ) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    self.erased.classic_actor_of(props, name)
  }

  fn lend_classic(&mut self, use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    self.erased.lend_classic(use_classic)
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.erased.stop_child(child);
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.erased.watch_ref(other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.erased.unwatch_ref(other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: U)
  where
    U: PartialEq,
  {
    self.erased.watch_ref_with_described(
      other,
      Box::new(message),
      eq_typed::<U>,
      ErasedWatchMessage::describe_type::<U>,
    );
  }

  fn watch_ref_with_debug(&mut self, other: &ActorRef<Infallible>, message: U)
  where
    U: PartialEq + fmt::Debug,
  {
    self.erased.watch_ref_with_described(
      other,
      Box::new(message),
      eq_typed::<U>,
      ErasedWatchMessage::describe_debug::<U>,
    );
  }

  fn watch_ref_with_any(&mut self, other: &ActorRef<Infallible>, message: U) {
    self.erased.watch_ref_with_described(
      other,
      Box::new(message),
      ErasedWatchMessage::same_object,
      ErasedWatchMessage::describe_any::<U>,
    );
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: U)
  where
    U: Clone + Send + Sync,
  {
    self.erased.set_receive_timeout_erased(timeout, Arc::new(message), ErasedTimerSchedulerView::<U>::clone_message);
  }

  fn cancel_receive_timeout(&mut self) {
    self.erased.cancel_receive_timeout();
  }

  fn log(&self) -> &dyn ActorLogger {
    self.erased.log()
  }

  fn set_logger_name(&mut self, name: &str) {
    self.erased.set_logger_name(name);
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<U>
  where
    U: Clone + Send + Sync,
  {
    let erased = self.erased.timer_scheduler_erased(ErasedTimerSchedulerView::<U>::clone_message);
    TimerScheduler::new(Arc::new(ErasedTimerSchedulerView::<U>::new(erased)))
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    self.erased.schedule_once_erased(delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<U>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased_adapt: ErasedMessageAdapter<Box<dyn Any + Send>> = Arc::new(move |msg| Self::erase_message(adapt(msg)));
    self.erased.spawn_message_adapter_erased(erased_adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<U>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased_adapt: ErasedMessageAdapter<Box<dyn Any + Send>> = Arc::new(move |msg| Self::erase_message(adapt(msg)));
    self.erased.message_adapter_erased(message_type, message_type_name, erased_adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<U>) {
    self.erased.ask_erased(request.map_target(Self::erase_message));
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<U>) {
    self.erased.pipe_to_self_erased(request.map_target(Self::erase_message));
  }

  fn cancel_all_timers(&mut self) {
    self.erased.cancel_all_timers();
  }

  fn now_monotonic(&self) -> Duration {
    self.erased.now_monotonic()
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    self.erased.schedule_supervisor_signal(delay, signal)
  }

  fn keep_behavior_on_failure(&mut self, behavior: &Behavior<U>) -> bool {
    if let Some(rewrap) = self.rewrap_on_failure {
      let outer = rewrap(behavior);
      let layers: Vec<(usize, Box<dyn Any + Send>)> = vec![(self.depth, Box::new(behavior.clone()))];
      return self.erased.keep_nested_behavior_on_failure_erased(layers, outer);
    }
    self.erased.keep_behavior_on_failure_erased(Box::new(behavior.clone()))
  }

  fn forget_behavior_on_failure(&mut self) {
    self.erased.forget_behavior_on_failure();
  }

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<U>> {
    if let Some(boxed) = self.erased.take_nested_behavior_on_failure_erased(TypeId::of::<Behavior<U>>(), self.depth) {
      if let Ok(nested) = boxed.downcast::<Behavior<U>>() {
        return Some(*nested);
      }
    }
    if self.depth == 0 {
      return self
        .erased
        .take_behavior_on_failure_erased(TypeId::of::<Behavior<U>>())
        .and_then(|boxed| boxed.downcast::<Behavior<U>>().ok())
        .map(|b| *b);
    }
    None
  }

  fn discard_message(&mut self, message: U) {
    self.erased.discard(CarriedMessage::new(message).into_message());
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    self.erased.publish_dropped(message, reason);
  }

  fn restart_stash_capacity(&self) -> usize {
    self.erased.restart_stash_capacity()
  }

  fn effector_scope(&mut self) -> Option<&mut EffectorScope> {
    self.erased.effector_scope()
  }

  fn as_erased_context(&mut self) -> Option<&mut dyn ErasedActorContext> {
    Some(self)
  }
}

impl<U: Send + 'static> ErasedActorContext for ErasedContextView<'_, U> {
  fn self_ref(&self) -> ActorRef<Box<dyn Any + Send>> {
    self.erased.self_ref()
  }

  fn self_message_type(&self) -> Option<TypeId> {
    self.erased.self_message_type()
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.erased.system()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.erased.execution_context()
  }

  fn on_unhandled(&mut self, message: Box<dyn Any + Send>) {
    self.erased.on_unhandled(message);
  }

  fn on_unhandled_empty(&mut self) {
    self.erased.on_unhandled_empty();
  }

  fn send_to_dead_letters(&mut self, message: Box<dyn Any + Send>) {
    self.erased.send_to_dead_letters(message);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.erased.children()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.erased.child(name)
  }

  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.erased.spawn_child(behavior, name, props)
  }

  fn classic_actor_of(
    &mut self,
    props: ClassicProps,
    name: Option<&str>,
  ) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    self.erased.classic_actor_of(props, name)
  }

  fn lend_classic(&mut self, use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    self.erased.lend_classic(use_classic)
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.erased.stop_child(child);
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.erased.watch_ref(other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.erased.unwatch_ref(other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: Box<dyn Any + Send>) {
    self.erased.watch_ref_with(other, message);
  }

  fn watch_ref_with_eq(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
  ) {
    self.erased.watch_ref_with_eq(other, message, eq_fn);
  }

  fn watch_ref_with_described(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
    describe: fn(Option<&(dyn Any + Send)>, &mut fmt::Formatter<'_>) -> fmt::Result,
  ) {
    self.erased.watch_ref_with_described(other, message, eq_fn, describe);
  }

  fn set_receive_timeout_erased(
    &mut self,
    timeout: Duration,
    message: Arc<dyn Any + Send + Sync>,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) {
    self.erased.set_receive_timeout_erased(timeout, message, clone_message);
  }

  fn cancel_receive_timeout(&mut self) {
    self.erased.cancel_receive_timeout();
  }

  fn log(&self) -> &dyn ActorLogger {
    self.erased.log()
  }

  fn set_logger_name(&mut self, name: &str) {
    self.erased.set_logger_name(name);
  }

  fn timer_scheduler_erased(
    &mut self,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) -> Arc<dyn TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>> {
    self.erased.timer_scheduler_erased(clone_message)
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    self.erased.schedule_once_erased(delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.erased.spawn_message_adapter_erased(adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.erased.message_adapter_erased(message_type, message_type_name, adapt)
  }

  fn register_message_adapter_extractor(
    &mut self,
    message_type: TypeId,
    extract: fn(Message) -> Result<Box<dyn Any + Send>, Message>,
  ) {
    self.erased.register_message_adapter_extractor(message_type, extract);
  }

  fn ask_erased(&mut self, request: AskRequest<Box<dyn Any + Send>>) {
    self.erased.ask_erased(request);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Box<dyn Any + Send>>) {
    self.erased.pipe_to_self_erased(request);
  }

  fn cancel_all_timers(&mut self) {
    self.erased.cancel_all_timers();
  }

  fn now_monotonic(&self) -> Duration {
    self.erased.now_monotonic()
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    self.erased.schedule_supervisor_signal(delay, signal)
  }

  fn has_heterogeneous_boundary(&self) -> bool {
    self.heterogeneous_boundary
  }

  fn nesting_depth(&self) -> usize {
    self.depth
  }

  fn current_behavior_erased(&self) -> Option<Box<dyn Any>> {
    if !self.heterogeneous_boundary {
      if let Some(current) = self.erased.current_behavior_erased() {
        return Some(current);
      }
    }
    if let Some(fallback) = self.fallback_current {
      return Some(Box::new(fallback.clone()) as Box<dyn Any>);
    }
    self.erased.current_behavior_erased()
  }

  fn keep_behavior_on_failure_erased(&mut self, behavior: Box<dyn Any>) -> bool {
    if let Some(rewrap) = self.rewrap_on_failure {
      if let Ok(typed) = behavior.downcast::<Behavior<U>>() {
        let outer = rewrap(&typed);
        let layers: Vec<(usize, Box<dyn Any + Send>)> = vec![(self.depth, typed)];
        return self.erased.keep_nested_behavior_on_failure_erased(layers, outer);
      }
      return false;
    }
    self.erased.keep_behavior_on_failure_erased(behavior)
  }

  fn keep_nested_behavior_on_failure_erased(
    &mut self,
    mut nested_layers: Vec<(usize, Box<dyn Any + Send>)>,
    outer: Box<dyn Any + Send>,
  ) -> bool {
    let rewrapped = match (self.rewrap_on_failure, outer.downcast::<Behavior<U>>()) {
      | (Some(rewrap), Ok(typed)) => {
        let next_outer = rewrap(&typed);
        nested_layers.push((self.depth, typed));
        next_outer
      },
      | (_, Ok(typed)) => typed,
      | (_, Err(original)) => original,
    };
    self.erased.keep_nested_behavior_on_failure_erased(nested_layers, rewrapped)
  }

  fn kept_behavior_depth(&self) -> Option<usize> {
    self.erased.kept_behavior_depth()
  }

  fn forget_behavior_on_failure(&mut self) {
    self.erased.forget_behavior_on_failure();
  }

  fn tie_behavior_to_failure(&mut self, failure: &Arc<()>) {
    self.erased.tie_behavior_to_failure(failure);
  }

  fn recall_behavior_of_failure(&mut self, failure: &Arc<()>) {
    self.erased.recall_behavior_of_failure(failure);
  }

  fn take_behavior_on_failure_erased(&mut self, expected_type: TypeId) -> Option<Box<dyn Any>> {
    self.erased.take_behavior_on_failure_erased(expected_type)
  }

  fn take_nested_behavior_on_failure_erased(
    &mut self,
    expected_type: TypeId,
    expected_depth: usize,
  ) -> Option<Box<dyn Any + Send>> {
    self.erased.take_nested_behavior_on_failure_erased(expected_type, expected_depth)
  }

  fn discard(&mut self, message: Message) {
    self.erased.discard(message);
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    self.erased.publish_dropped(message, reason);
  }

  fn restart_stash_capacity(&self) -> usize {
    self.erased.restart_stash_capacity()
  }

  fn effector_scope(&mut self) -> Option<&mut EffectorScope> {
    self.erased.effector_scope()
  }
}

/// Compares two boxed messages as values of `U`.
fn eq_typed<U: PartialEq + 'static>(left: &(dyn Any + Send), right: &(dyn Any + Send)) -> bool {
  match (left.downcast_ref::<U>(), right.downcast_ref::<U>()) {
    | (Some(l), Some(r)) => l == r,
    | _ => false,
  }
}
