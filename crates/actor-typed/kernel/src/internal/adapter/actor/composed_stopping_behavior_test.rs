// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{
  boxed::Box,
  string::{String, ToString},
  sync::Arc,
  vec::Vec,
};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, TaskExecutor};

use super::{ComposedStoppingBehavior, ComposedStoppingError};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::supervision::SupervisorSignal,
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};

struct NoopContext;

impl ActorContext<u32> for NoopContext {
  fn self_ref(&self) -> ActorRef<u32> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn current_behavior(&self) -> Behavior<u32> {
    Behaviors::empty()
  }

  fn on_unhandled(&mut self, _message: u32) {}

  fn on_unhandled_empty(&mut self) {}

  fn send_to_dead_letters(&mut self, _message: u32) {}

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    Vec::new()
  }

  fn child(&self, _name: &str) -> Option<ActorRef<Infallible>> {
    None
  }

  fn spawn_child(
    &mut self,
    _behavior: ChildBehavior,
    _name: Option<&str>,
    _props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn stop_child(&mut self, _child: &ActorRef<Infallible>) {}

  fn watch_ref(&mut self, _other: &ActorRef<Infallible>) {}

  fn unwatch_ref(&mut self, _other: &ActorRef<Infallible>) {}

  fn watch_ref_with(&mut self, _other: &ActorRef<Infallible>, _message: u32) {}

  fn watch_ref_with_any(&mut self, _other: &ActorRef<Infallible>, _message: u32) {}

  fn set_receive_timeout(&mut self, _timeout: Duration, _message: u32) {}

  fn cancel_receive_timeout(&mut self) {}

  fn log(&self) -> &dyn ActorLogger {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn set_logger_name(&mut self, _name: &str) {}

  fn schedule_supervisor_signal(&mut self, _delay: Duration, _signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<u32> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn schedule_once_erased(
    &mut self,
    _delay: Duration,
    _target: &ActorRef<Infallible>,
    _payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn spawn_message_adapter_erased(
    &mut self,
    _adapt: ErasedMessageAdapter<u32>,
    _name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn message_adapter_erased(
    &mut self,
    _message_type: TypeId,
    _message_type_name: &'static str,
    _adapt: ErasedMessageAdapter<u32>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("unused in ComposedStoppingBehavior unit tests")
  }

  fn ask_erased(&mut self, _request: AskRequest<u32>) {}

  fn pipe_to_self_erased(&mut self, _request: PipeToSelfRequest<u32>) {}
}

#[test]
fn receive_and_receive_any_fail_with_a_typed_error_while_stopping() {
  let guard = ComposedStoppingBehavior::new(Behaviors::empty::<u32>(), None);
  let mut ctx = NoopContext;

  let err = guard.receive(&mut ctx, 42).expect_err("stopping behavior must reject messages");
  assert_eq!(err.downcast_ref(), Some(&ComposedStoppingError::MessageWhileStopping));
  assert!(err.to_string().contains("Stopping, should never receive a message"));

  let err = guard.receive_any(&mut ctx, Box::new(42u32)).expect_err("stopping behavior must reject erased messages");
  assert_eq!(err.downcast_ref(), Some(&ComposedStoppingError::MessageWhileStopping));
  assert!(err.to_string().contains("Stopping, should never receive a message"));
}

#[test]
fn non_post_stop_signal_fails_with_a_typed_error() {
  let guard = ComposedStoppingBehavior::new(Behaviors::empty::<u32>(), None);
  let mut ctx = NoopContext;

  let err = guard
    .receive_signal(&mut ctx, &Signal::PreRestart)
    .expect_err("ComposedStoppingBehavior must reject non-PostStop signals");
  let unexpected = ComposedStoppingError::UnexpectedSignal { signal: String::from("PreRestart") };
  assert_eq!(err.downcast_ref(), Some(&unexpected));
  assert!(
    err.to_string().contains("The ComposedStoppingBehavior should only ever receive a PostStop signal"),
    "unexpected error message: {err}"
  );
}

#[test]
fn post_stop_forwards_to_non_deferred_previous_behavior_and_runs_callback() {
  let order = Arc::new(AtomicUsize::new(0));
  let post_stop_seen = Arc::new(AtomicUsize::new(0));
  let callback_seen = Arc::new(AtomicUsize::new(0));

  let order_for_signal = Arc::clone(&order);
  let post_stop_ref = Arc::clone(&post_stop_seen);
  let previous = Behaviors::receive_with_signal(
    |_ctx, _msg: u32| Behaviors::same(),
    move |_ctx, signal| {
      if matches!(signal, Signal::PostStop) {
        post_stop_ref.store(order_for_signal.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
      }
      Behaviors::same()
    },
  );

  let order_for_cb = Arc::clone(&order);
  let callback_ref = Arc::clone(&callback_seen);
  let guard = ComposedStoppingBehavior::new(
    previous,
    Some(Arc::new(move || {
      callback_ref.store(order_for_cb.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
    })),
  );
  let mut ctx = NoopContext;

  let next = guard.receive_signal(&mut ctx, &Signal::PostStop).expect("PostStop succeeds");
  assert!(next.is_instance(&Behaviors::empty()), "ComposedStoppingBehavior returns empty after PostStop");
  assert_eq!(post_stop_seen.load(Ordering::SeqCst), 1, "previous behavior receives PostStop first");
  assert_eq!(callback_seen.load(Ordering::SeqCst), 2, "stop callback runs after previous PostStop");
}

#[test]
fn post_stop_skips_deferred_previous_behavior_and_still_runs_callback() {
  let setup_called = Arc::new(AtomicUsize::new(0));
  let callback_called = Arc::new(AtomicUsize::new(0));

  let setup_ref = Arc::clone(&setup_called);
  let deferred = Behaviors::setup::<u32, _>(move |_ctx| {
    setup_ref.fetch_add(1, Ordering::SeqCst);
    Behaviors::empty()
  });
  let callback_ref = Arc::clone(&callback_called);
  let guard = ComposedStoppingBehavior::new(
    deferred,
    Some(Arc::new(move || {
      callback_ref.fetch_add(1, Ordering::SeqCst);
    })),
  );
  let mut ctx = NoopContext;

  let next = guard.receive_signal(&mut ctx, &Signal::PostStop).expect("PostStop succeeds on deferred");
  assert!(next.is_instance(&Behaviors::empty()));
  assert_eq!(setup_called.load(Ordering::SeqCst), 0, "deferred previous behavior must not be started on PostStop");
  assert_eq!(callback_called.load(Ordering::SeqCst), 1, "stop callback still runs");
}
