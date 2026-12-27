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

use alloc::{boxed::Box, format, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  scheduler::{Cancellable, TaskExecutor},
  supervision::ActorError,
};

use super::InterceptorBehavior;
use crate::{
  actor_ref::ActorRef,
  behavior::{
    error::BehaviorProtocolError, AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, ExtensibleBehavior,
    PartialReceive, ReceiveTarget, Signal,
  },
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::{behavior::ErasedInterceptorBehavior, context::erased::ErasedActorContext, supervision::SupervisorSignal},
  logging::ActorLogger,
  props::Props,
  stash::StashBuffer,
  timer::TimerScheduler,
};

struct CountingContext {
  erased_calls: usize,
}

impl CountingContext {
  fn new() -> Self {
    Self { erased_calls: 0 }
  }
}

impl ActorContext<u32> for CountingContext {
  fn self_ref(&self) -> ActorRef<u32> {
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    panic!("unused in InterceptorBehavior unit tests")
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
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn stop_child(&mut self, _child: &ActorRef<Infallible>) {}

  fn watch_ref(&mut self, _other: &ActorRef<Infallible>) {}

  fn unwatch_ref(&mut self, _other: &ActorRef<Infallible>) {}

  fn watch_ref_with(&mut self, _other: &ActorRef<Infallible>, _message: u32) {}

  fn watch_ref_with_any(&mut self, _other: &ActorRef<Infallible>, _message: u32) {}

  fn set_receive_timeout(&mut self, _timeout: Duration, _message: u32) {}

  fn cancel_receive_timeout(&mut self) {}

  fn log(&self) -> &dyn ActorLogger {
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn set_logger_name(&mut self, _name: &str) {}

  fn schedule_supervisor_signal(&mut self, _delay: Duration, _signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<u32> {
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn schedule_once_erased(
    &mut self,
    _delay: Duration,
    _target: &ActorRef<Infallible>,
    _payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn spawn_message_adapter_erased(
    &mut self,
    _adapt: ErasedMessageAdapter<u32>,
    _name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn message_adapter_erased(
    &mut self,
    _message_type: TypeId,
    _message_type_name: &'static str,
    _adapt: ErasedMessageAdapter<u32>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("unused in InterceptorBehavior unit tests")
  }

  fn ask_erased(&mut self, _request: AskRequest<u32>) {}

  fn pipe_to_self_erased(&mut self, _request: PipeToSelfRequest<u32>) {}

  fn as_erased_context(&mut self) -> Option<&mut dyn ErasedActorContext> {
    self.erased_calls += 1;
    None
  }
}

struct PassThroughInterceptor {
  id: usize,
  seen: Arc<AtomicUsize>,
}

impl CountingContext {
  fn try_delegate_to(&mut self, behavior: Behavior<u32>) -> Result<Behavior<u32>, ActorError> {
    (self as &mut dyn ActorContext<u32>).try_delegate(behavior, 1)
  }
}

/// A behavior that keeps the default `receive_any`.
struct Extensible;

impl ExtensibleBehavior<u32> for Extensible {
  fn receive(&self, _ctx: &mut dyn ActorContext<u32>, _message: u32) -> Result<Behavior<u32>, ActorError> {
    Ok(Behaviors::same())
  }

  fn receive_signal(&self, _ctx: &mut dyn ActorContext<u32>, _signal: &Signal) -> Result<Behavior<u32>, ActorError> {
    Ok(Behaviors::same())
  }
}

impl BehaviorInterceptor<u32, u32> for PassThroughInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<u32>,
    message: u32,
    target: &ReceiveTarget<'_, u32>,
  ) -> Result<PartialReceive<u32>, ActorError> {
    self.seen.fetch_add(1, Ordering::Relaxed);
    target.apply(ctx, message)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.downcast_ref::<Self>().is_some_and(|o| o.id == self.id)
  }
}

#[test]
fn deduplicate_skips_erased_context_view_for_same_unhandled_stopped_and_receive() {
  let seen = Arc::new(AtomicUsize::new(0));
  let interceptor = Arc::new(PassThroughInterceptor { id: 1, seen: Arc::clone(&seen) });
  let nested = Behaviors::receive_message(|msg: u32| match msg {
    | 1 => Behaviors::same(),
    | 2 => Behaviors::unhandled(),
    | 3 => Behaviors::stopped(),
    | _ => Behaviors::receive_message(|_: u32| Behaviors::same()),
  });
  let behavior = InterceptorBehavior::new(interceptor, nested);
  let mut ctx = CountingContext::new();

  let same = behavior.receive_in_place(&mut ctx, &mut Some(1)).expect("same succeeds");
  assert!(same.is_same());
  let unhandled = behavior.receive_in_place(&mut ctx, &mut Some(2)).expect("unhandled succeeds");
  assert!(unhandled.is_unhandled());
  let stopped = behavior.receive_in_place(&mut ctx, &mut Some(3)).expect("stopped succeeds");
  assert!(!stopped.is_alive());
  let next = behavior.receive_in_place(&mut ctx, &mut Some(4)).expect("transition succeeds");
  assert!(next.is_alive());
  assert!(!next.is_same());

  assert_eq!(seen.load(Ordering::Relaxed), 4);
  // Each receive calls ReceiveTarget::apply once (1 `as_erased_context` check),
  // and `deduplicate` short-circuits all 4 results without calling `as_erased_context`.
  assert_eq!(ctx.erased_calls, 4, "deduplicate must not construct ErasedContextView for non-deferred results");
}

#[test]
fn homogeneous_deduplicate_still_starts_and_deduplicates_deferred_results() {
  let seen = Arc::new(AtomicUsize::new(0));
  let interceptor = Arc::new(PassThroughInterceptor { id: 7, seen: Arc::clone(&seen) });
  let duplicate_seen = Arc::clone(&seen);
  let nested = Behaviors::receive_message(move |msg: u32| match msg {
    | 1 => Behaviors::setup(|_| Behaviors::same()),
    | _ => {
      let dup_seen = Arc::clone(&duplicate_seen);
      Behaviors::setup(move |_| {
        let dup_seen = Arc::clone(&dup_seen);
        Behaviors::intercept(
          move || PassThroughInterceptor { id: 7, seen: Arc::clone(&dup_seen) },
          Behaviors::receive_message(|_: u32| Behaviors::same()),
        )
      })
    },
  });
  let behavior = InterceptorBehavior::new(interceptor, nested);
  let mut ctx = CountingContext::new();

  let started_same = behavior.receive_in_place(&mut ctx, &mut Some(1)).expect("deferred same succeeds");
  assert!(started_same.is_same());

  let deduplicated = behavior.receive_in_place(&mut ctx, &mut Some(2)).expect("deferred duplicate succeeds");
  assert!(deduplicated.is_alive());
  // Sending a message through the deduplicated behavior should invoke the interceptor only once.
  let before = seen.load(Ordering::Relaxed);
  let _ = deduplicated.interpret_message(&mut ctx, 99).expect("deduplicated receive succeeds");
  assert_eq!(seen.load(Ordering::Relaxed) - before, 1, "duplicate interceptor must be deduplicated");
}

/// Returns the protocol failure that `result` holds, not a panic and not a bare text.
fn protocol_error<R>(result: Result<R, ActorError>) -> BehaviorProtocolError {
  let error = result.err().expect("the run returns the failure");
  error.downcast_ref::<BehaviorProtocolError>().expect("the failure keeps its type").clone()
}

#[test]
fn special_and_deferred_behaviors_return_a_typed_failure_for_an_input() {
  let mut ctx = CountingContext::new();
  for behavior in [Behaviors::same(), Behaviors::unhandled()] {
    let expected = BehaviorProtocolError::NotExecutable { behavior: format!("{behavior:?}") };
    assert_eq!(protocol_error(behavior.interpret_message(&mut ctx, 1)), expected);
    assert_eq!(protocol_error(behavior.interpret_signal(&mut ctx, &Signal::PostStop)), expected);
    assert_eq!(protocol_error(behavior.interpret_any_message(&mut ctx, Box::new(1_u32))), expected);
    assert_eq!(protocol_error(ctx.try_delegate_to(behavior)), expected);
  }
  let deferred = Behaviors::setup(|_| Behaviors::empty::<u32>());
  let expected = BehaviorProtocolError::DeferredNotStarted { behavior: format!("{deferred:?}") };
  assert_eq!(protocol_error(deferred.interpret_message(&mut ctx, 1)), expected);
  assert_eq!(protocol_error(deferred.interpret_any_message(&mut ctx, Box::new(1_u32))), expected);
}

#[test]
fn a_message_of_another_type_returns_a_typed_failure() {
  let mut ctx = CountingContext::new();
  let receive = Behaviors::receive_message(|_: u32| Behaviors::same());
  let extensible = Behavior::from_extensible(Arc::new(Extensible));
  for behavior in [receive, extensible] {
    assert_eq!(
      protocol_error(behavior.interpret_any_message(&mut ctx, Box::new("text"))),
      BehaviorProtocolError::IncompatibleMessage { expected: "u32" }
    );
  }
}

#[test]
fn an_unstash_that_starts_with_unhandled_returns_a_typed_failure_and_keeps_the_messages() {
  let mut ctx = CountingContext::new();
  let stash = StashBuffer::<u32>::new(1);
  assert!(stash.try_stash(1).is_ok());
  let result = stash.try_unstash_all(&mut ctx, Behaviors::unhandled());
  assert_eq!(protocol_error(result), BehaviorProtocolError::UnhandledUnstashStart);
  assert_eq!(stash.size(), 1);
}

#[test]
fn two_different_transform_messages_return_a_typed_failure_with_both_places() {
  let mut ctx = CountingContext::new();
  let inner = Behaviors::receive_message(|_: u32| Behaviors::same()).transform_messages(|m: u32| Some(m));
  let outer = inner.transform_messages(|m: u32| Some(m));
  match protocol_error(outer.start(&mut ctx)) {
    | BehaviorProtocolError::TransformMessagesConflict { outer, inner } => {
      assert_eq!(outer.file(), file!());
      assert_eq!(outer.line(), inner.line() + 1);
    },
    | other => panic!("expected a conflict, got {other:?}"),
  }
}

#[test]
fn a_context_without_an_erased_view_returns_a_typed_failure_when_the_type_changes() {
  let mut ctx = CountingContext::new();
  let started =
    Behaviors::receive_message(|_: &'static str| Behaviors::same()).transform_messages(|_: u32| Some("text"));
  assert_eq!(protocol_error(started.start(&mut ctx)), BehaviorProtocolError::MissingErasedContext);
}
