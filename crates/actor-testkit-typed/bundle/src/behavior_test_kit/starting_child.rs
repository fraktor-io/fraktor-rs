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

//! A child of a stubbed actor context while its behavior starts.

use std::{
  any::{Any, TypeId},
  convert::Infallible,
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_path::ActorPath,
  scheduler::{Cancellable, TaskExecutor},
};
use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  behavior::Behavior,
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::{context::erased::ErasedActorContext, timer::TimerSchedulerImpl},
  logging::ActorLogger,
  props::Props,
};

use crate::behavior_test_kit::{
  actor_system_stub::ActorSystemStub,
  actor_thread_guard::ActorThreadGuard,
  effect::WatchedWithErased,
  message_queue::MessageQueue,
  stubbed::StubbedActorContext,
  test_inbox::{next_uid, TestInbox},
  BehaviorTestKit,
};

/// The context a child of a stubbed actor context starts in, before the test
/// names the child's message type.
///
/// Pekko's `StubbedActorContext.spawn` makes the child's `BehaviorTestKitImpl`
/// at once, which starts the child (`StubbedActorContext.scala:115-129`). The
/// context does not know the child's message type when it spawns the child,
/// so the child starts in this context, which records what the child does
/// with its messages boxed. The test kit of the child takes this record over,
/// typed, when the test first reads the child.
use fraktor_actor_typed_kernel::internal::supervision::SupervisorSignal;
pub(crate) struct StartingChild {
  context: StubbedActorContext<Box<dyn Any + Send>>,
  actor_ref: ActorRef<Box<dyn Any + Send>>,
  path: ActorPath,
  uid: i32,
  queue: MessageQueue,
  dead_letters: (ActorPath, i32, MessageQueue),
}

impl StartingChild {
  /// Creates the context of the child at `path` with `uid`, whose reference
  /// is `actor_ref`, whose messages are queued in `queue`, and which shares
  /// `system` with its parent context.
  pub(crate) fn new(
    actor_ref: ActorRef<Box<dyn Any + Send>>,
    path: ActorPath,
    uid: i32,
    queue: MessageQueue,
    system: Arc<ActorSystemStub>,
  ) -> Self {
    // The context sends to the child's own inbox, so an adapter the child makes
    // while it starts (`self` in Pekko's `ActorContextImpl.scala:316-333`)
    // reaches the inbox the child's test kit reads after the start.
    let context =
      StubbedActorContext::with_inbox_and_system(TestInbox::of_ref(actor_ref.clone(), queue.clone()), system);
    let dead_letters = (StubbedActorContext::<()>::dead_letters_path(), next_uid(), MessageQueue::default());
    Self { context, actor_ref, path, uid, queue, dead_letters }
  }

  /// Returns the test kit of the child, which runs `current`, the behavior
  /// the child started with from `initial`, and takes over what the child did
  /// while it started.
  pub(crate) fn into_test_kit<U: Send + 'static>(
    self,
    initial: UserValue<Behavior<U>>,
    current: UserValue<Behavior<U>>,
  ) -> BehaviorTestKit<U> {
    let self_inbox = TestInbox::over(self.path, self.uid, self.queue);
    let (path, uid, queue) = self.dead_letters;
    let dead_letters = TestInbox::over(path, uid, queue);
    BehaviorTestKit::resumed(initial, current, self.context.into_typed(self_inbox, dead_letters))
  }

  /// Marks the calling thread as the one the child runs on until the guard
  /// is dropped.
  pub(crate) fn enter_actor_thread(&self) -> ActorThreadGuard {
    self.context.enter_actor_thread()
  }
}

impl ErasedActorContext for StartingChild {
  fn self_ref(&self) -> ActorRef<Box<dyn Any + Send>> {
    self.actor_ref.clone()
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.context.system()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    ActorContext::execution_context(&self.context)
  }

  fn on_unhandled(&mut self, message: Box<dyn Any + Send>) {
    ActorContext::on_unhandled(&mut self.context, message);
  }

  fn on_unhandled_empty(&mut self) {
    ActorContext::on_unhandled_empty(&mut self.context);
  }

  fn send_to_dead_letters(&mut self, message: Box<dyn Any + Send>) {
    self.dead_letters.2.push(message);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    ActorContext::children(&self.context)
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    ActorContext::child(&self.context, name)
  }

  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    ActorContext::spawn_child(&mut self.context, behavior, name, props)
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    ActorContext::stop_child(&mut self.context, child);
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    ActorContext::watch_ref(&mut self.context, other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    ActorContext::unwatch_ref(&mut self.context, other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: Box<dyn Any + Send>) {
    self.watch_ref_with_eq(other, message, WatchedWithErased::never_equal);
  }

  fn watch_ref_with_eq(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
  ) {
    self.context.record_watched_with_erased(other, message, eq_fn);
  }

  fn set_receive_timeout_erased(
    &mut self,
    timeout: Duration,
    message: Arc<dyn Any + Send + Sync>,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) {
    ErasedActorContext::set_receive_timeout_erased(&mut self.context, timeout, message, clone_message);
  }

  fn cancel_receive_timeout(&mut self) {
    ErasedActorContext::cancel_receive_timeout(&mut self.context);
  }

  fn log(&self) -> &dyn ActorLogger {
    ActorContext::log(&self.context)
  }

  fn set_logger_name(&mut self, name: &str) {
    ActorContext::set_logger_name(&mut self.context, name);
  }

  fn timer_scheduler_erased(
    &mut self,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) -> Arc<dyn TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>> {
    self.context.erased_timer_scheduler(clone_message)
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    ActorContext::schedule_once_erased(&mut self.context, delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    ActorContext::spawn_message_adapter_erased(&mut self.context, adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    ActorContext::message_adapter_erased(&mut self.context, message_type, message_type_name, adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<Box<dyn Any + Send>>) {
    ActorContext::ask_erased(&mut self.context, request);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Box<dyn Any + Send>>) {
    ActorContext::pipe_to_self_erased(&mut self.context, request);
  }

  fn cancel_all_timers(&mut self) {
    ActorContext::cancel_all_timers(&mut self.context);
  }

  fn now_monotonic(&self) -> Duration {
    ActorContext::now_monotonic(&self.context)
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    ActorContext::schedule_supervisor_signal(&mut self.context, delay, signal)
  }
}
