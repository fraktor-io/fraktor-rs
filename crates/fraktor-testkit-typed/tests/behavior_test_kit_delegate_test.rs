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

//! `ActorContext::delegate` records an unhandled event in contexts other than
//! the real-system adapter when the delegator consumes a non-`Clone` message
//! by value and returns `Behaviors::unhandled()` (#304).

use std::{
  any::{Any, TypeId},
  convert::Infallible,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  behavior::{Behavior, Behaviors},
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::supervision::SupervisorSignal,
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, StubbedActorContext};

#[derive(Debug, PartialEq, Eq)]
struct NonClone(u32);

fn consuming_unhandled() -> Behavior<NonClone> {
  Behaviors::receive(|_ctx: &mut dyn ActorContext<NonClone>, _msg: NonClone| Behaviors::unhandled())
}

fn delegating() -> Behavior<NonClone> {
  Behaviors::receive(|ctx: &mut dyn ActorContext<NonClone>, msg: NonClone| ctx.delegate(consuming_unhandled(), msg))
}

#[test]
fn behavior_test_kit_records_consumed_unhandled_delegation() {
  let mut kit = BehaviorTestKit::new(delegating());

  kit.run(NonClone(1));

  assert_eq!(kit.context().consumed_unhandled_count(), 1);
  assert!(kit.context().unhandled_messages().is_empty());
}

#[test]
fn behavior_test_kit_records_consumed_unhandled_delegation_of_starting_child() {
  let slot: Arc<Mutex<Option<ActorRef<NonClone>>>> = Arc::new(Mutex::new(None));
  let slot_in = Arc::clone(&slot);
  let mut parent = BehaviorTestKit::new(Behaviors::setup(move |ctx| {
    let child = Behaviors::setup(|child_ctx: &mut dyn ActorContext<NonClone>| {
      child_ctx.delegate(consuming_unhandled(), NonClone(2))
    });
    *slot_in.lock().unwrap() = Some(ctx.spawn(child, "child"));
    Behaviors::ignore::<()>()
  }));
  let child = slot.lock().unwrap().clone().expect("the child was spawned");

  let child_kit = parent.child_test_kit(&child);

  assert_eq!(child_kit.context().consumed_unhandled_count(), 1);
}

/// A context that exposes no [`ErasedActorContext`] view and records
/// consumed unhandled events itself.
///
/// [`ErasedActorContext`]: fraktor_actor_typed::internal::context::ErasedActorContext
struct CountingContext<T: 'static> {
  inner: StubbedActorContext<T>,
  consumed_unhandled: usize,
}

impl<T: Send + 'static> ActorContext<T> for CountingContext<T> {
  fn self_ref(&self) -> ActorRef<T> {
    self.inner.self_ref()
  }

  fn system(&self) -> &dyn ActorSystemView {
    ActorContext::system(&self.inner)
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

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq,
  {
    self.inner.watch_ref_with(other, message);
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: T)
  where
    T: Clone + Send + Sync,
  {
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

  fn timer_scheduler(&mut self) -> TimerScheduler<T>
  where
    T: Clone + Send + Sync,
  {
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

#[test]
fn custom_context_without_erased_view_receives_consumed_unhandled_delegation() {
  let mut context = CountingContext { inner: StubbedActorContext::new("custom"), consumed_unhandled: 0 };

  let ctx: &mut dyn ActorContext<NonClone> = &mut context;
  let next = ctx.delegate(consuming_unhandled(), NonClone(3));

  assert!(!next.is_unhandled());
  assert_eq!(context.consumed_unhandled, 1);
}
