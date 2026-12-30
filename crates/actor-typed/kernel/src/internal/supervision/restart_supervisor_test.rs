// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{boxed::Box, sync::Arc, vec, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::scheduler::{Cancellable, TaskExecutor},
  pattern::{calculate_delay, seed_calculate_delay},
};

use super::RestartSupervisor;
use crate::{
  actor_ref::ActorRef,
  behavior::{BackoffSupervisorStrategy, Behavior, Behaviors},
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::{context::erased::ErasedActorContext, supervision::FailureMatcher, supervision::SupervisorSignal},
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};

struct NoopCancellable;

impl Cancellable for NoopCancellable {
  fn cancel(&self) -> bool {
    true
  }

  fn is_cancelled(&self) -> bool {
    false
  }
}

struct RecordingContext {
  scheduled_delays: Vec<Duration>,
}

impl RecordingContext {
  fn new() -> Self {
    Self { scheduled_delays: Vec::new() }
  }
}

impl ActorContext<()> for RecordingContext {
  fn self_ref(&self) -> ActorRef<()> {
    panic!("unused in RestartSupervisor unit tests")
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    panic!("unused in RestartSupervisor unit tests")
  }

  fn current_behavior(&self) -> Behavior<()> {
    Behaviors::empty()
  }

  fn on_unhandled(&mut self, _message: ()) {}

  fn on_unhandled_empty(&mut self) {}

  fn send_to_dead_letters(&mut self, _message: ()) {}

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
    panic!("unused in RestartSupervisor unit tests")
  }

  fn stop_child(&mut self, _child: &ActorRef<Infallible>) {}

  fn watch_ref(&mut self, _other: &ActorRef<Infallible>) {}

  fn unwatch_ref(&mut self, _other: &ActorRef<Infallible>) {}

  fn watch_ref_with(&mut self, _other: &ActorRef<Infallible>, _message: ()) {}

  fn watch_ref_with_any(&mut self, _other: &ActorRef<Infallible>, _message: ()) {}

  fn set_receive_timeout(&mut self, _timeout: Duration, _message: ()) {}

  fn cancel_receive_timeout(&mut self) {}

  fn log(&self) -> &dyn ActorLogger {
    panic!("unused in RestartSupervisor unit tests")
  }

  fn set_logger_name(&mut self, _name: &str) {}

  fn schedule_supervisor_signal(&mut self, delay: Duration, _signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    self.scheduled_delays.push(delay);
    Arc::new(NoopCancellable)
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<()> {
    panic!("unused in RestartSupervisor unit tests")
  }

  fn schedule_once_erased(
    &mut self,
    _delay: Duration,
    _target: &ActorRef<Infallible>,
    _payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    panic!("unused in RestartSupervisor unit tests")
  }

  fn spawn_message_adapter_erased(
    &mut self,
    _adapt: ErasedMessageAdapter<()>,
    _name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("unused in RestartSupervisor unit tests")
  }

  fn message_adapter_erased(
    &mut self,
    _message_type: TypeId,
    _message_type_name: &'static str,
    _adapt: ErasedMessageAdapter<()>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    panic!("unused in RestartSupervisor unit tests")
  }

  fn ask_erased(&mut self, _request: AskRequest<()>) {}

  fn pipe_to_self_erased(&mut self, _request: PipeToSelfRequest<()>) {}

  fn as_erased_context(&mut self) -> Option<&mut dyn ErasedActorContext> {
    None
  }
}

fn backoff(min_backoff: Duration, max_backoff: Duration, random_factor: f64) -> RestartSupervisor<()> {
  let strategy = BackoffSupervisorStrategy::new(min_backoff, max_backoff, random_factor).with_logging_enabled(false);
  RestartSupervisor::backoff(Behaviors::empty(), FailureMatcher::any(), &strategy)
}

#[test]
fn backoff_restart_delegates_to_classic_calculate_delay() {
  let (min, max, factor) = (Duration::from_millis(100), Duration::from_secs(10), 0.5);
  seed_calculate_delay(12345);
  let expected_0 = calculate_delay(0, min, max, factor);
  let expected_1 = calculate_delay(1, min, max, factor);

  seed_calculate_delay(12345);
  let supervisor = backoff(min, max, factor);
  let mut ctx = RecordingContext::new();
  supervisor.prepare_restart(&mut ctx, true).expect("first restart schedules backoff");
  supervisor.prepare_restart(&mut ctx, true).expect("second restart schedules backoff");

  assert_eq!(ctx.scheduled_delays, vec![expected_0, expected_1]);
}

#[test]
fn backoff_restart_preserves_durations_above_u64_max_nanos() {
  let min = Duration::from_secs(20_000_000_000);
  let max = Duration::from_secs(50_000_000_000);
  let supervisor = backoff(min, max, 0.0);
  let mut ctx = RecordingContext::new();
  supervisor.prepare_restart(&mut ctx, true).expect("first restart");
  supervisor.prepare_restart(&mut ctx, true).expect("second restart");
  supervisor.prepare_restart(&mut ctx, true).expect("third restart");

  assert_eq!(
    ctx.scheduled_delays,
    vec![Duration::from_secs(20_000_000_000), Duration::from_secs(40_000_000_000), Duration::from_secs(50_000_000_000)]
  );
}
