// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor context without an erased view.

use std::{
  any::{Any, TypeId},
  convert::Infallible,
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, TaskExecutor};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behavior,
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::supervision::SupervisorSignal,
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::behavior_test_kit::stubbed::StubbedActorContext;

/// A context that implements only the required methods of `ActorContext`, so
/// it has no erased view (#510).
pub(super) struct PlainContext<T: Send + 'static> {
  pub(super) inner: StubbedActorContext<T>,
  pub(super) consumed_unhandled: usize,
}

impl<T: Clone + PartialEq + Send + Sync + 'static> ActorContext<T> for PlainContext<T> {
  fn self_ref(&self) -> ActorRef<T> {
    self.inner.self_ref()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.inner.execution_context()
  }

  fn current_behavior(&self) -> Behavior<T> {
    self.inner.current_behavior()
  }

  fn on_unhandled(&mut self, message: T) {
    self.inner.on_unhandled(message);
  }

  fn on_unhandled_empty(&mut self) {
    self.consumed_unhandled += 1;
  }

  fn send_to_dead_letters(&mut self, message: T) {
    self.inner.send_to_dead_letters(message);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.inner.children()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.inner.child(name)
  }

  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.spawn_child(behavior, name, props)
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.inner.stop_child(child);
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.inner.watch_ref(other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.inner.unwatch_ref(other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T) {
    self.inner.watch_ref_with(other, message);
  }

  fn watch_ref_with_any(&mut self, other: &ActorRef<Infallible>, message: T) {
    self.inner.watch_ref_with_any(other, message);
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: T) {
    self.inner.set_receive_timeout(timeout, message);
  }

  fn cancel_receive_timeout(&mut self) {
    ActorContext::cancel_receive_timeout(&mut self.inner);
  }

  fn log(&self) -> &dyn ActorLogger {
    self.inner.log()
  }

  fn set_logger_name(&mut self, name: &str) {
    self.inner.set_logger_name(name);
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    self.inner.schedule_supervisor_signal(delay, signal)
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<T> {
    self.inner.timer_scheduler()
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    self.inner.schedule_once_erased(delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<T>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.spawn_message_adapter_erased(adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<T>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.message_adapter_erased(message_type, message_type_name, adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<T>) {
    self.inner.ask_erased(request);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<T>) {
    self.inner.pipe_to_self_erased(request);
  }
}
