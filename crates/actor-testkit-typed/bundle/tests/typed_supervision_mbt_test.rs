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

//! Replays the runs of `crates/actor-typed/kernel/specs/interface/typed_supervision_contract.qnt`
//! directly against real `Behaviors::supervise`, `SupervisorStrategy`,
//! `Behavior`, `StubbedActorContext`, and `SupervisorSignal` (#2196). The
//! runs the harness replays are replayed twice, once with the supervisor built
//! by `Behaviors::supervise(..).on_failure` and once by the chained
//! `Behavior::on_failure` and `Behavior::on_failure_any` (#1397).

use std::{
  any,
  any::{Any, TypeId},
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  convert,
  convert::Infallible,
  error::Error,
  fmt, fs, io,
  panic::panic_any,
  path::Path,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::{Cancellable, TaskExecutor},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::{ActorError, FailureCause},
  },
  message::Message,
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal, SupervisorStrategy, Terminated,
  },
  context,
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::{
    context::erased,
    supervision::{RestartSupervisorError, SupervisorSignal},
    timer::TimerSchedulerImpl,
  },
  logging,
  logging::{ActorLogger, LogLevel},
  props::Props,
  timer::TimerScheduler,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, behavior_test_kit::stubbed::StubbedActorContext, logging_test_kit::LoggingTestKit,
  test_probe::TestProbe, TestKitSettings,
};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result as QuintResult, State, Step,
};
use serde::{de, Deserialize};
#[derive(Debug)]
struct ErrA;

impl fmt::Display for ErrA {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("ErrA")
  }
}

impl Error for ErrA {}

#[derive(Debug)]
struct ErrB;

impl fmt::Display for ErrB {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("ErrB")
  }
}

impl Error for ErrB {}

fn de_itf_int<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
  D: serde::Deserializer<'de>,
{
  #[derive(Deserialize)]
  #[serde(untagged)]
  enum ItfInt {
    Plain(i64),
    BigInt {
      #[serde(rename = "#bigint")]
      value: String,
    },
  }
  match ItfInt::deserialize(deserializer)? {
    | ItfInt::Plain(n) => Ok(n),
    | ItfInt::BigInt { value } => value.parse::<i64>().map_err(de::Error::custom),
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  strategy: String,
  target_err: String,
  #[serde(deserialize_with = "de_itf_int")]
  max_restarts: i64,
  stop_children: bool,
  catcher_enabled: bool,
  phase: String,
  #[serde(deserialize_with = "de_itf_int")]
  restart_count: i64,
  #[serde(deserialize_with = "de_itf_int")]
  waiting_children: i64,
  #[serde(deserialize_with = "de_itf_int")]
  stash_len: i64,
  #[serde(deserialize_with = "de_itf_int")]
  dropped_count: i64,
  #[serde(deserialize_with = "de_itf_int")]
  dropped_with_input: i64,
  #[serde(deserialize_with = "de_itf_int")]
  unowned_signals_delivered: i64,
  #[serde(deserialize_with = "de_itf_int")]
  unowned_signals_received: i64,
  timers_active: bool,
  #[serde(deserialize_with = "de_itf_int")]
  pre_restart_count: i64,
  escalated: bool,
  child_failed_sent: bool,
  parent_error_logged: bool,
  #[serde(deserialize_with = "de_itf_int")]
  error_log_count: i64,
  last_action: String,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Cmd {
  SpawnChild,
  ArmTimer,
  FailA,
  FailB,
  Ping,
}

struct CountingLogger {
  error_count: Arc<AtomicUsize>,
}

impl ActorLogger for CountingLogger {
  fn log(&self, level: LogLevel, _message: &str, _cause: Option<FailureCause>, _marker: Option<&str>) {
    if level == LogLevel::Error {
      self.error_count.fetch_add(1, Ordering::SeqCst);
    }
  }

  fn is_enabled(&self, _level: LogLevel) -> bool {
    true
  }
}

/// Captures `SupervisorSignal`s and `Dropped` events for deterministic 1:1 replay
/// over a real `StubbedActorContext<Cmd>`.
struct ReplayContext {
  inner: StubbedActorContext<Cmd>,
  logger: CountingLogger,
  error_count: Arc<AtomicUsize>,
  dropped_count: usize,
  dropped_with_input: usize,
  scheduled_restart: Option<SupervisorSignal>,
  reset_signal: Option<SupervisorSignal>,
  timers_active: Arc<AtomicBool>,
  active_children: Vec<ActorRef<Infallible>>,
  waiting_children: Vec<ActorRef<Infallible>>,
}

impl ReplayContext {
  fn new(timers_active: Arc<AtomicBool>) -> Self {
    let error_count = Arc::new(AtomicUsize::new(0));
    Self {
      inner: StubbedActorContext::new("supervised"),
      logger: CountingLogger { error_count: Arc::clone(&error_count) },
      error_count,
      dropped_count: 0,
      dropped_with_input: 0,
      scheduled_restart: None,
      reset_signal: None,
      timers_active,
      active_children: Vec::new(),
      waiting_children: Vec::new(),
    }
  }
}

impl ActorContext<Cmd> for ReplayContext {
  fn self_ref(&self) -> ActorRef<Cmd> {
    self.inner.self_ref()
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.inner.system()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    ActorContext::execution_context(&self.inner)
  }

  fn current_behavior(&self) -> Behavior<Cmd> {
    self.inner.current_behavior()
  }

  fn on_unhandled(&mut self, message: Cmd) {
    self.inner.on_unhandled(message);
  }

  fn on_unhandled_empty(&mut self) {
    ActorContext::on_unhandled_empty(&mut self.inner);
  }

  fn send_to_dead_letters(&mut self, message: Cmd) {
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
    let child = self.inner.spawn_child(behavior, name, props);
    self.active_children.push(child.to_nothing());
    child
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.inner.stop_child(child);
    if let Some(pos) = self.active_children.iter().position(|c| c == child) {
      let stopped = self.active_children.swap_remove(pos);
      self.waiting_children.push(stopped);
    }
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.inner.watch_ref(other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.inner.unwatch_ref(other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: Cmd)
  where
    Cmd: PartialEq,
  {
    self.inner.watch_ref_with(other, message);
  }

  fn watch_ref_with_any(&mut self, other: &ActorRef<Infallible>, message: Cmd) {
    self.inner.watch_ref_with_any(other, message);
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: Cmd)
  where
    Cmd: Clone + Send + Sync,
  {
    self.inner.set_receive_timeout(timeout, message);
  }

  fn cancel_receive_timeout(&mut self) {
    ActorContext::cancel_receive_timeout(&mut self.inner);
  }

  fn log(&self) -> &dyn ActorLogger {
    &self.logger
  }

  fn set_logger_name(&mut self, name: &str) {
    self.inner.set_logger_name(name);
  }

  fn keep_behavior_on_failure(&mut self, behavior: &Behavior<Cmd>) -> bool {
    self.inner.keep_behavior_on_failure(behavior)
  }

  fn forget_behavior_on_failure(&mut self) {
    self.inner.forget_behavior_on_failure();
  }

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<Cmd>> {
    self.inner.take_behavior_on_failure()
  }

  fn cancel_all_timers(&mut self) {
    self.inner.cancel_all_timers();
    self.timers_active.store(false, Ordering::SeqCst);
  }

  fn now_monotonic(&self) -> Duration {
    self.inner.now_monotonic()
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    self.dropped_count += 1;
    if reason == "Stash is full in [RestartSupervisor]"
      && (message.payload_type_name().contains("Cmd") || message.payload_type_name().contains("Signal"))
    {
      self.dropped_with_input += 1;
    }
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    match signal {
      | SupervisorSignal::ScheduledRestart { .. } => self.scheduled_restart = Some(signal),
      | SupervisorSignal::ResetRestartCount { .. } => self.reset_signal = Some(signal),
    }
    self.inner.schedule_supervisor_signal(delay, signal)
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<Cmd> {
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
    adapt: ErasedMessageAdapter<Cmd>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.spawn_message_adapter_erased(adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Cmd>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.message_adapter_erased(message_type, message_type_name, adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<Cmd>) {
    self.inner.ask_erased(request);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Cmd>) {
    self.inner.pipe_to_self_erased(request);
  }

  fn as_erased_context(&mut self) -> Option<&mut dyn erased::ErasedActorContext> {
    Some(self)
  }
}

impl erased::ErasedActorContext for ReplayContext {
  fn self_ref(&self) -> ActorRef<Box<dyn any::Any + Send>> {
    ActorContext::self_ref(&self.inner).unsafe_upcast()
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.inner.system()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    ActorContext::execution_context(&self.inner)
  }

  fn on_unhandled(&mut self, message: Box<dyn any::Any + Send>) {
    if let Ok(cmd) = message.downcast::<Cmd>() {
      ActorContext::on_unhandled(&mut self.inner, *cmd);
    }
  }

  fn on_unhandled_empty(&mut self) {
    ActorContext::on_unhandled_empty(&mut self.inner);
  }

  fn send_to_dead_letters(&mut self, message: Box<dyn any::Any + Send>) {
    if let Ok(cmd) = message.downcast::<Cmd>() {
      ActorContext::send_to_dead_letters(&mut self.inner, *cmd);
    }
  }

  fn children(&self) -> Vec<ActorRef<convert::Infallible>> {
    ActorContext::children(&self.inner)
  }

  fn child(&self, name: &str) -> Option<ActorRef<convert::Infallible>> {
    ActorContext::child(&self.inner, name)
  }

  fn spawn_child(
    &mut self,
    behavior: context::ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn any::Any + Send>> {
    ActorContext::spawn_child(self, behavior, name, props)
  }

  fn stop_child(&mut self, child: &ActorRef<convert::Infallible>) {
    ActorContext::stop_child(self, child);
  }

  fn watch_ref(&mut self, other: &ActorRef<convert::Infallible>) {
    ActorContext::watch_ref(&mut self.inner, other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<convert::Infallible>) {
    ActorContext::unwatch_ref(&mut self.inner, other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<convert::Infallible>, message: Box<dyn any::Any + Send>) {
    if let Ok(cmd) = message.downcast::<Cmd>() {
      ActorContext::watch_ref_with(&mut self.inner, other, *cmd);
    }
  }

  fn set_receive_timeout_erased(
    &mut self,
    timeout: Duration,
    message: Arc<dyn any::Any + Send + Sync>,
    clone_message: fn(&(dyn any::Any + Send + Sync)) -> Box<dyn any::Any + Send>,
  ) {
    erased::ErasedActorContext::set_receive_timeout_erased(&mut self.inner, timeout, message, clone_message);
  }

  fn cancel_receive_timeout(&mut self) {
    ActorContext::cancel_receive_timeout(&mut self.inner);
  }

  fn log(&self) -> &dyn logging::ActorLogger {
    ActorContext::log(&self.inner)
  }

  fn set_logger_name(&mut self, name: &str) {
    ActorContext::set_logger_name(&mut self.inner, name);
  }

  fn timer_scheduler_erased(
    &mut self,
    clone_message: fn(&(dyn any::Any + Send + Sync)) -> Box<dyn any::Any + Send>,
  ) -> Arc<dyn TimerSchedulerImpl<Arc<dyn any::Any + Send + Sync>>> {
    erased::ErasedActorContext::timer_scheduler_erased(&mut self.inner, clone_message)
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<convert::Infallible>,
    payload: Box<dyn context::ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    ActorContext::schedule_once_erased(&mut self.inner, delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: context::ErasedMessageAdapter<Box<dyn any::Any + Send>>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn any::Any + Send>> {
    erased::ErasedActorContext::spawn_message_adapter_erased(&mut self.inner, adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: any::TypeId,
    message_type_name: &'static str,
    adapt: context::ErasedMessageAdapter<Box<dyn any::Any + Send>>,
  ) -> ActorRef<Box<dyn any::Any + Send>> {
    erased::ErasedActorContext::message_adapter_erased(&mut self.inner, message_type, message_type_name, adapt)
  }

  fn ask_erased(&mut self, request: context::AskRequest<Box<dyn any::Any + Send>>) {
    erased::ErasedActorContext::ask_erased(&mut self.inner, request);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Box<dyn any::Any + Send>>) {
    erased::ErasedActorContext::pipe_to_self_erased(&mut self.inner, request);
  }

  fn cancel_all_timers(&mut self) {
    ActorContext::cancel_all_timers(self);
  }

  fn now_monotonic(&self) -> Duration {
    ActorContext::now_monotonic(self)
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    ActorContext::schedule_supervisor_signal(self, delay, signal)
  }

  fn current_behavior_erased(&self) -> Option<Box<dyn any::Any>> {
    erased::ErasedActorContext::current_behavior_erased(&self.inner)
  }

  fn keep_behavior_on_failure_erased(&mut self, behavior: Box<dyn any::Any>) -> bool {
    erased::ErasedActorContext::keep_behavior_on_failure_erased(&mut self.inner, behavior)
  }

  fn forget_behavior_on_failure(&mut self) {
    ActorContext::forget_behavior_on_failure(self);
  }

  fn take_behavior_on_failure_erased(&mut self, expected_type: any::TypeId) -> Option<Box<dyn any::Any>> {
    erased::ErasedActorContext::take_behavior_on_failure_erased(&mut self.inner, expected_type)
  }

  fn kept_behavior_depth(&self) -> Option<usize> {
    erased::ErasedActorContext::kept_behavior_depth(&self.inner)
  }

  fn keep_nested_behavior_on_failure_erased(
    &mut self,
    nested_layers: Vec<(usize, Box<dyn any::Any + Send>)>,
    outer: Box<dyn any::Any + Send>,
  ) -> bool {
    erased::ErasedActorContext::keep_nested_behavior_on_failure_erased(&mut self.inner, nested_layers, outer)
  }

  fn take_nested_behavior_on_failure_erased(
    &mut self,
    expected_type: any::TypeId,
    expected_depth: usize,
  ) -> Option<Box<dyn any::Any + Send>> {
    erased::ErasedActorContext::take_nested_behavior_on_failure_erased(&mut self.inner, expected_type, expected_depth)
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    ActorContext::publish_dropped(self, message, reason);
  }

  fn restart_stash_capacity(&self) -> usize {
    ActorContext::restart_stash_capacity(self)
  }
}

struct ReplayHarness {
  strategy_name: String,
  target_err: String,
  max_restarts: i64,
  stop_children: bool,
  catcher_enabled: bool,
  behavior: Behavior<Cmd>,
  ctx: ReplayContext,
  phase: String,
  restart_count: i64,
  stash_len: i64,
  timers_active: Arc<AtomicBool>,
  pre_restart_count: Arc<AtomicUsize>,
  unowned_signals: Arc<AtomicUsize>,
  unowned_signals_received: i64,
  start_fail_err: Arc<Mutex<VecDeque<String>>>,
  starts: Arc<AtomicUsize>,
  escalated: bool,
  child_failed_sent: bool,
  parent_error_logged: bool,
  parent_error_count: usize,
  last_action: String,
}

impl ReplayHarness {
  fn init(
    strategy_name: &str,
    target_err: &str,
    max_restarts: i64,
    stop_children: bool,
    catcher_enabled: bool,
    construction: Construction,
  ) -> Self {
    let timers_active = Arc::new(AtomicBool::new(false));
    let pre_restart_count = Arc::new(AtomicUsize::new(0));
    let unowned_signals = Arc::new(AtomicUsize::new(0));
    let start_fail_err: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(VecDeque::new()));
    let starts = Arc::new(AtomicUsize::new(0));
    let starts_clone = Arc::clone(&starts);

    let timers_clone = Arc::clone(&timers_active);
    let pre_clone = Arc::clone(&pre_restart_count);
    let unowned_clone = Arc::clone(&unowned_signals);
    let start_fail_clone = Arc::clone(&start_fail_err);

    let inner = Behaviors::try_setup(move |_ctx| {
      starts_clone.fetch_add(1, Ordering::SeqCst);
      if let Some(err_name) = start_fail_clone.lock().unwrap().pop_front() {
        return match err_name.as_str() {
          | "ErrA" => Err(ActorError::from(ErrA)),
          | "ErrB" => Err(ActorError::from(ErrB)),
          | other => panic!("unknown start err: {other}"),
        };
      }
      let timers_msg = Arc::clone(&timers_clone);
      let pre_sig = Arc::clone(&pre_clone);
      let unowned_sig = Arc::clone(&unowned_clone);
      Ok(Behaviors::try_receive_with_signal(
        move |ctx: &mut dyn ActorContext<Cmd>, msg: Cmd| match msg {
          | Cmd::SpawnChild => {
            let _child = ctx.spawn_anonymous(Behaviors::ignore::<()>());
            Ok(Behaviors::same())
          },
          | Cmd::ArmTimer => {
            timers_msg.store(true, Ordering::SeqCst);
            Ok(Behaviors::same())
          },
          | Cmd::FailA => Err(ActorError::from(ErrA)),
          | Cmd::FailB => Err(ActorError::from(ErrB)),
          | Cmd::Ping => Ok(Behaviors::same()),
        },
        move |_ctx: &mut dyn ActorContext<Cmd>, sig: &Signal| {
          match sig {
            | Signal::PreRestart => {
              pre_sig.fetch_add(1, Ordering::SeqCst);
            },
            | Signal::Supervisor(_) => {
              unowned_sig.fetch_add(1, Ordering::SeqCst);
            },
            | _ => {},
          }
          Ok(Behaviors::same())
        },
      ))
    });

    let strat: SupervisorStrategy = match strategy_name {
      | "Resume" => SupervisorStrategy::resume(),
      | "Stop" => SupervisorStrategy::stop(),
      | "Restart" => {
        let mut s = SupervisorStrategy::restart().with_stop_children(stop_children).with_stash_capacity(2);
        if max_restarts >= 0 {
          s = s.with_limit(max_restarts as u32, Duration::from_secs(60));
        }
        s.into()
      },
      | "Backoff" => {
        let mut s =
          SupervisorStrategy::restart_with_backoff(Duration::from_millis(10), Duration::from_millis(100), 0.0)
            .with_stop_children(stop_children)
            .with_stash_capacity(2);
        if max_restarts > 0 {
          s = s.with_max_restarts(max_restarts as u32);
        }
        s.into()
      },
      | other => panic!("unknown strategy: {other}"),
    };

    let supervised = match (construction, target_err) {
      | (Construction::Supervise, "ErrA") => Behaviors::supervise(inner).on_failure::<ErrA>(strat),
      | (Construction::Supervise, "ErrB") => Behaviors::supervise(inner).on_failure::<ErrB>(strat),
      | (Construction::Supervise, "Any") => Behaviors::supervise(inner).on_failure_any(strat),
      | (Construction::Chained, "ErrA") => inner.on_failure::<ErrA>(strat),
      | (Construction::Chained, "ErrB") => inner.on_failure::<ErrB>(strat),
      | (Construction::Chained, "Any") => inner.on_failure_any(strat),
      | (_, other) => panic!("unknown target_err: {other}"),
    };

    Self {
      strategy_name: strategy_name.to_string(),
      target_err: target_err.to_string(),
      max_restarts,
      stop_children,
      catcher_enabled,
      behavior: supervised,
      ctx: ReplayContext::new(Arc::clone(&timers_active)),
      phase: "Starting".to_string(),
      restart_count: 0,
      stash_len: 0,
      timers_active,
      pre_restart_count,
      unowned_signals,
      unowned_signals_received: 0,
      start_fail_err,
      starts,
      escalated: false,
      child_failed_sent: false,
      parent_error_logged: false,
      parent_error_count: 0,
      last_action: "init".to_string(),
    }
  }

  fn apply_action(&mut self, action: &str) {
    if action.starts_with("initWith(") {
      return;
    }
    match action {
      | "startOk" => {
        let started = self.behavior.clone().start(&mut self.ctx).expect("startOk must succeed");
        self.behavior = started.validate_as_initial();
        self.phase = "Running".to_string();
        self.last_action = "startOk".to_string();
      },
      | "spawnChild" => {
        let next = self.behavior.interpret_message(&mut self.ctx, Cmd::SpawnChild).expect("spawnChild").into_behavior();
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        self.last_action = "spawnChild".to_string();
      },
      | "armTimer" => {
        let next = self.behavior.interpret_message(&mut self.ctx, Cmd::ArmTimer).expect("armTimer").into_behavior();
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        self.last_action = "armTimer".to_string();
      },
      | "receiveWhileRestarting" => {
        let before_dropped = self.ctx.dropped_count;
        let next = self.behavior.interpret_message(&mut self.ctx, Cmd::Ping).expect("stash ping").into_behavior();
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        if self.ctx.dropped_count > before_dropped {
          self.last_action = "dropOverflowMessage".to_string();
        } else {
          self.stash_len += 1;
          self.last_action = "stashMessage".to_string();
        }
      },
      | "childTerminated" => {
        let child = self.ctx.waiting_children.remove(0);
        let sig = Signal::Terminated(Terminated::new(&child));
        let next = self.behavior.interpret_signal(&mut self.ctx, &sig).expect("childTerminated");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        if self.ctx.waiting_children.is_empty() && self.ctx.scheduled_restart.is_none() {
          self.phase = "Running".to_string();
          self.stash_len = 0;
          self.last_action = "childTerminatedRestartComplete".to_string();
        } else {
          self.last_action = "childTerminated".to_string();
        }
      },
      | "scheduledRestartFired" => {
        let sig = self.ctx.scheduled_restart.take().expect("scheduled_restart must be pending");
        let next = self.behavior.interpret_supervisor_signal(&mut self.ctx, sig).expect("scheduledRestart");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        if self.ctx.waiting_children.is_empty() {
          self.phase = "Running".to_string();
          self.stash_len = 0;
          self.last_action = "scheduledRestartComplete".to_string();
        } else {
          self.last_action = "scheduledRestartWaitingChildren".to_string();
        }
      },
      | "unownedSupervisorSignal" => {
        let unowned = SupervisorSignal::ResetRestartCount { current: 0, owner_id: u64::MAX };
        let next = self.behavior.interpret_supervisor_signal(&mut self.ctx, unowned).expect("unowned signal");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        // The supervisor passes the signal on while the behavior runs; while it
        // waits to restart, the signal reaches the empty placeholder.
        if self.phase == "Running" {
          self.unowned_signals_received += 1;
          self.last_action = "unownedSignalDelivered".to_string();
        } else {
          self.last_action = "unownedSignalWhileRestarting".to_string();
        }
      },
      | "resetBackoffCount" => {
        let sig = self.ctx.reset_signal.take().expect("reset_signal must be pending");
        let next = self.behavior.interpret_supervisor_signal(&mut self.ctx, sig).expect("resetBackoffCount");
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
        self.restart_count = 0;
        self.last_action = "resetBackoffCount".to_string();
      },
      | a if a.starts_with("scheduledRestartSetupFailed(") || a.starts_with("lastChildStoppedSetupFailed(") => {
        let err_name = if a.contains("\"ErrA\"") { "ErrA" } else { "ErrB" };
        self.start_fail_err.lock().unwrap().push_back(err_name.to_string());
        let restarted = if a.starts_with("lastChildStoppedSetupFailed(") {
          let child = self.ctx.waiting_children.remove(0);
          self.behavior.interpret_signal(&mut self.ctx, &Signal::Terminated(Terminated::new(&child)))
        } else {
          let sig = self.ctx.scheduled_restart.take().expect("scheduled_restart must be pending");
          self.behavior.interpret_supervisor_signal(&mut self.ctx, sig)
        };
        match restarted {
          | Err(_) => {
            self.phase = "Stopped".to_string();
            self.stash_len = 0;
            self.escalated = true;
            self.child_failed_sent = true;
            self.parent_error_logged = true;
            self.parent_error_count += 1;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "scheduledRestartSetupMismatch".to_string();
          },
          | Ok(next) if !next.is_alive() => {
            self.phase = "Failed".to_string();
            self.stash_len = 0;
            self.escalated = false;
            self.child_failed_sent = true;
            self.parent_error_logged = false;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "scheduledRestartSetupLimitFailed".to_string();
          },
          | Ok(next) => {
            self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
            self.restart_count += 1;
            self.parent_error_logged = false;
            self.phase = "WaitingRestart".to_string();
            self.last_action = "scheduledRestartSetupRetry".to_string();
          },
        }
      },
      | a if a.starts_with("failOnStart(") => {
        let err_name = if a.contains("\"ErrA\"") { "ErrA" } else { "ErrB" };
        self.start_fail_err.lock().unwrap().push_back(err_name.to_string());
        match self.behavior.clone().start(&mut self.ctx) {
          | Err(_) => {
            self.phase = "Stopped".to_string();
            self.escalated = true;
            self.child_failed_sent = true;
            self.parent_error_logged = true;
            self.parent_error_count += 1;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "startFailedPropagate".to_string();
          },
          | Ok(next) if !next.is_alive() => {
            // The parent gets `Terminated`: `start_failure_signal_test` and
            // `child_end_signal.qnt` check it on a real system.
            self.phase = "Failed".to_string();
            self.escalated = false;
            self.child_failed_sent = false;
            self.parent_error_logged = false;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = "startFailedStop".to_string();
          },
          | Ok(next) => {
            self.behavior = next;
            self.restart_count += 1;
            self.parent_error_logged = false;
            self.phase = "WaitingRestart".to_string();
            self.last_action = "startFailedPrepareRestart".to_string();
          },
        }
      },
      | a if a.starts_with("failOnMessageWithFailingRestart(") => {
        // failOnMessageWithFailingRestart("ErrA", "ActorError", "ErrB", 2)
        let args: Vec<&str> = a
          .trim_start_matches("failOnMessageWithFailingRestart(")
          .trim_end_matches(')')
          .split(',')
          .map(|arg| arg.trim().trim_matches('"'))
          .collect();
        let failures: usize = args[3].parse().expect("setupFailures");
        for _ in 0..failures {
          self.start_fail_err.lock().unwrap().push_back(args[2].to_string());
        }
        let starts_before = self.starts.load(Ordering::SeqCst);
        let cmd = if args[0] == "ErrA" { Cmd::FailA } else { Cmd::FailB };
        match self.behavior.interpret_message(&mut self.ctx, cmd).map(PartialReceive::into_behavior) {
          | Err(_) => {
            // Each failed setup ran; the chain stopped at the last of them.
            let ran = self.starts.load(Ordering::SeqCst) - starts_before;
            self.restart_count += ran as i64;
            self.phase = "Stopped".to_string();
            self.escalated = true;
            self.child_failed_sent = true;
            self.parent_error_logged = true;
            self.parent_error_count += 1;
            self.start_fail_err.lock().unwrap().clear();
            self.last_action = "failRestartSetupEscalate".to_string();
          },
          | Ok(next) => {
            self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
            // The failed setups and the one that succeeded all ran.
            assert_eq!(
              self.starts.load(Ordering::SeqCst) - starts_before,
              failures + 1,
              "the chain must run the setup again after each failure"
            );
            assert!(self.start_fail_err.lock().unwrap().is_empty(), "every failing setup must have run");
            // The behavior the successful setup made handles the next message.
            let next = self
              .behavior
              .interpret_message(&mut self.ctx, Cmd::Ping)
              .expect("the restarted behavior runs")
              .into_behavior();
            self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
            self.restart_count += (failures + 1) as i64;
            self.phase = "Running".to_string();
            self.last_action = "failRestartSetupRetried".to_string();
          },
        }
        self.timers_active.store(false, Ordering::SeqCst);
      },
      | a if a.starts_with("failOnMessage(") => {
        let cmd = if a.contains("\"ErrA\"") { Cmd::FailA } else { Cmd::FailB };
        let pre_before = self.pre_restart_count.load(Ordering::SeqCst);
        match self.behavior.interpret_message(&mut self.ctx, cmd).map(PartialReceive::into_behavior) {
          | Err(_) => {
            self.phase = "Stopped".to_string();
            self.escalated = true;
            self.child_failed_sent = true;
            self.parent_error_logged = true;
            self.parent_error_count += 1;
            self.timers_active.store(false, Ordering::SeqCst);
            let matched = self.target_err == "Any"
              || (self.target_err == "ErrA" && a.contains("\"ErrA\""))
              || (self.target_err == "ErrB" && a.contains("\"ErrB\""));
            self.last_action =
              if !matched { "failMismatchEscalate".to_string() } else { "failRestartLimitEscalate".to_string() };
          },
          | Ok(next) if !next.is_alive() => {
            self.phase = "Failed".to_string();
            self.escalated = false;
            self.child_failed_sent = true;
            self.parent_error_logged = false;
            self.timers_active.store(false, Ordering::SeqCst);
            self.last_action = if self.strategy_name == "Backoff" {
              "failBackoffLimitFailed".to_string()
            } else {
              "failStop".to_string()
            };
          },
          | Ok(next) => {
            self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canon");
            let pre_after = self.pre_restart_count.load(Ordering::SeqCst);
            self.parent_error_logged = false;
            if self.strategy_name == "Resume" {
              self.phase = "Running".to_string();
              self.last_action = "failResume".to_string();
            } else if pre_after > pre_before {
              self.restart_count += 1;
              if !self.ctx.waiting_children.is_empty() || self.ctx.scheduled_restart.is_some() {
                self.phase = "WaitingRestart".to_string();
                self.last_action = "failPrepareRestart".to_string();
              } else {
                self.phase = "Running".to_string();
                self.last_action = "failRestartImmediate".to_string();
              }
            } else {
              panic!("unexpected Ok transition without Resume or PreRestart");
            }
          },
        }
      },
      | unknown => panic!("unknown Quint action in typed_supervision trace: {unknown}"),
    }
  }

  fn observe(&self) -> Observed {
    Observed {
      strategy: self.strategy_name.clone(),
      target_err: self.target_err.clone(),
      max_restarts: self.max_restarts,
      stop_children: self.stop_children,
      catcher_enabled: self.catcher_enabled,
      phase: self.phase.clone(),
      restart_count: self.restart_count,
      waiting_children: self.ctx.waiting_children.len() as i64,
      stash_len: self.stash_len,
      dropped_count: self.ctx.dropped_count as i64,
      dropped_with_input: self.ctx.dropped_with_input as i64,
      unowned_signals_delivered: self.unowned_signals.load(Ordering::SeqCst) as i64,
      unowned_signals_received: self.unowned_signals_received,
      timers_active: self.timers_active.load(Ordering::SeqCst),
      pre_restart_count: self.pre_restart_count.load(Ordering::SeqCst) as i64,
      escalated: self.escalated,
      child_failed_sent: self.child_failed_sent,
      parent_error_logged: self.parent_error_logged,
      error_log_count: (self.ctx.error_count.load(Ordering::SeqCst) + self.parent_error_count) as i64,
      last_action: self.last_action.clone(),
    }
  }
}

/// What the parent of a replayed actor hears when the actor ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ending {
  Terminated,
  ChildFailed,
}

/// Spawns `child` under a parent that watches it, and hands what the parent
/// hears to `heard`.
fn spawn_under_parent<R: fmt::Debug + Send + 'static>(
  kit: &ActorTestKit,
  child: Behavior<Cmd>,
  heard: impl Fn(Ending) -> R + Clone + Send + Sync + 'static,
  probe: &TestProbe<R>,
) -> ActorRef<Cmd> {
  let children = kit.create_test_probe::<ActorRef<Cmd>>();
  let (spawned, reports) = (children.actor_ref().clone(), probe.actor_ref().clone());
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let child = ctx.spawn(child.clone(), "supervised");
    ctx.watch(&child);
    spawned.tell(child);
    let (heard, reports) = (heard.clone(), reports.clone());
    Behaviors::receive_signal(move |_ctx, signal| {
      match signal {
        | Signal::Terminated(_) => reports.tell(heard(Ending::Terminated)),
        | Signal::ChildFailed(_) => reports.tell(heard(Ending::ChildFailed)),
        | _ => return Behaviors::unhandled(),
      }
      Behaviors::same()
    })
  }));
  children.receive_message()
}

/// Replays a `Stop` supervision run on a real `ActorTestKit` + user guardian
/// and observes actual system-wide `LogLevel::Error` events via `LoggingTestKit`.
fn replay_live_stop_run(run_name: &str, rows: &[Row], construction: Construction) -> Result<(), Box<Divergence>> {
  let first = rows.first().unwrap_or_else(|| panic!("{run_name}: empty trace"));
  let kit = ActorTestKit::new("TypedSupervisionLiveMbt");
  let probe = kit.create_test_probe::<Ending>();
  let error_count = Arc::new(AtomicUsize::new(0));
  let parent_logged = Arc::new(AtomicBool::new(false));
  let mut actor: Option<ActorRef<Cmd>> = None;
  let mut phase = "Starting".to_string();
  let mut child_failed_sent = false;
  let mut last_action = "init".to_string();

  for (step_idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | a if a.starts_with("initWith(") => {},
      | "startOk" => {
        let inner = Behaviors::receive(|_ctx, msg: Cmd| match msg {
          | Cmd::FailA => panic_any(ErrA),
          | Cmd::FailB => panic_any(ErrB),
          | _ => Behaviors::same(),
        });
        let behavior = match construction {
          | Construction::Supervise => Behaviors::supervise(inner).on_failure::<ErrA>(SupervisorStrategy::stop()),
          | Construction::Chained => inner.on_failure::<ErrA>(SupervisorStrategy::stop()),
        };
        actor = Some(spawn_under_parent(&kit, behavior, |ending| ending, &probe));
        phase = "Running".to_string();
        last_action = "startOk".to_string();
      },
      | a if a.starts_with("failOnMessage(") => {
        let target = actor.as_ref().expect("actor must be spawned before failOnMessage");
        let cmd = if a.contains("\"ErrA\"") { Cmd::FailA } else { Cmd::FailB };
        let count_c = Arc::clone(&error_count);
        let parent_c = Arc::clone(&parent_logged);
        LoggingTestKit::custom(move |event| {
          if event.level() == LogLevel::Error {
            let prev = count_c.fetch_add(1, Ordering::SeqCst);
            if prev >= 1 {
              parent_c.store(true, Ordering::SeqCst);
            }
            return true;
          }
          false
        })
        .with_occurrences(1)
        .with_check_excess(false)
        .expect(kit.system(), || {
          target.tell(cmd);
          child_failed_sent = probe.receive_message() == Ending::ChildFailed;
        });
        phase = "Failed".to_string();
        last_action = "failStop".to_string();
      },
      | other => panic!("{run_name} step {step_idx}: unsupported live action {other}"),
    }

    let actual = Observed {
      strategy: first.state.strategy.clone(),
      target_err: first.state.target_err.clone(),
      max_restarts: first.state.max_restarts,
      stop_children: first.state.stop_children,
      catcher_enabled: first.state.catcher_enabled,
      phase: phase.clone(),
      restart_count: 0,
      waiting_children: 0,
      stash_len: 0,
      dropped_count: 0,
      dropped_with_input: 0,
      unowned_signals_delivered: 0,
      unowned_signals_received: 0,
      timers_active: false,
      pre_restart_count: 0,
      escalated: false,
      child_failed_sent,
      parent_error_logged: parent_logged.load(Ordering::SeqCst),
      error_log_count: error_count.load(Ordering::SeqCst) as i64,
      last_action: last_action.clone(),
    };
    if actual != row.state {
      return Err(Box::new(Divergence {
        run: run_name.to_string(),
        step: step_idx,
        action: row.action.clone(),
        expected: row.state.clone(),
        actual,
      }));
    }
  }
  Ok(())
}

/// A message of another type than the supervised behavior's `Cmd`, sent
/// through `unsafe_upcast`.
struct Bypassed;

/// Hands each `Cmd` on as `Any`, so the behavior below it also takes the
/// `Bypassed` messages that reach it past the supervisor's `around_receive`.
struct CmdToAny;

impl BehaviorInterceptor<Cmd, Box<dyn Any + Send>> for CmdToAny {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Cmd>,
    message: Cmd,
    target: &ReceiveTarget<'_, Box<dyn Any + Send>>,
  ) -> Result<PartialReceive<Box<dyn Any + Send>>, ActorError> {
    target.apply(ctx, Box::new(message))
  }
}

/// Replays a run that fails on a `Bypassed` message on a real `ActorTestKit`:
/// the supervisor's `around_receive` never sees that message, so the run
/// checks that the failure still reaches the supervisor.
fn replay_live_bypassed_run(run_name: &str, rows: &[Row], construction: Construction) -> Result<(), Box<Divergence>> {
  let first = rows.first().unwrap_or_else(|| panic!("{run_name}: empty trace"));
  let kit = ActorTestKit::new("TypedSupervisionBypassedMbt");
  // `None` is the answer of a running actor to a `Cmd`.
  let probe = kit.create_test_probe::<Option<Ending>>();
  let starts = Arc::new(AtomicUsize::new(0));
  let pre_restarts = Arc::new(AtomicUsize::new(0));
  let error_count = Arc::new(AtomicUsize::new(0));
  let mut actor: Option<ActorRef<Cmd>> = None;
  let mut phase = "Starting".to_string();
  let mut ending: Option<Ending> = None;
  let mut last_action = "init".to_string();

  for (step_idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | a if a.starts_with("initWith(") => {},
      | "startOk" => {
        let starts = Arc::clone(&starts);
        let pre_restarts = Arc::clone(&pre_restarts);
        let pong = probe.actor_ref().clone();
        let inner = Behaviors::setup(move |_ctx| {
          starts.fetch_add(1, Ordering::SeqCst);
          let pong = pong.clone();
          let pre_restarts = Arc::clone(&pre_restarts);
          Behaviors::try_receive_with_signal(
            move |_ctx, message: Box<dyn Any + Send>| {
              if message.is::<Bypassed>() {
                return Err(ActorError::from(ErrA));
              }
              pong.tell(None);
              Ok(Behaviors::same())
            },
            move |_ctx, signal| {
              if matches!(signal, Signal::PreRestart) {
                pre_restarts.fetch_add(1, Ordering::SeqCst);
              }
              Ok(Behaviors::same())
            },
          )
        });
        let intercepted = Behaviors::intercept(|| CmdToAny, inner);
        let strategy = SupervisorStrategy::restart().with_stop_children(first.state.stop_children);
        let supervised = match construction {
          | Construction::Supervise => Behaviors::supervise(intercepted).on_failure::<ErrA>(strategy),
          | Construction::Chained => intercepted.on_failure::<ErrA>(strategy),
        };
        actor = Some(spawn_under_parent(&kit, supervised, Some, &probe));
        phase = "Running".to_string();
        last_action = "startOk".to_string();
      },
      | a if a.starts_with("failOnBypassedMessage(") => {
        let target = actor.as_ref().expect("actor must be spawned before failOnBypassedMessage");
        let count = Arc::clone(&error_count);
        LoggingTestKit::custom(move |event| {
          let is_error = event.level() == LogLevel::Error;
          if is_error {
            count.fetch_add(1, Ordering::SeqCst);
          }
          is_error
        })
        .with_occurrences(1)
        .with_check_excess(false)
        .expect(kit.system(), || {
          target.unsafe_upcast::<Bypassed>().tell(Bypassed);
          target.tell(Cmd::Ping);
          ending = probe.receive_message();
        });
        let alive = ending.is_none();
        phase = if alive { "Running" } else { "Stopped" }.to_string();
        last_action = if alive { "failRestartImmediate" } else { "failMismatchEscalate" }.to_string();
      },
      | other => panic!("{run_name} step {step_idx}: unsupported live action {other}"),
    }

    let actual = Observed {
      strategy: first.state.strategy.clone(),
      target_err: first.state.target_err.clone(),
      max_restarts: first.state.max_restarts,
      stop_children: first.state.stop_children,
      catcher_enabled: first.state.catcher_enabled,
      phase: phase.clone(),
      restart_count: starts.load(Ordering::SeqCst).saturating_sub(1) as i64,
      waiting_children: 0,
      stash_len: 0,
      dropped_count: 0,
      dropped_with_input: 0,
      unowned_signals_delivered: 0,
      unowned_signals_received: 0,
      timers_active: false,
      pre_restart_count: pre_restarts.load(Ordering::SeqCst) as i64,
      escalated: ending.is_some(),
      child_failed_sent: ending == Some(Ending::ChildFailed),
      parent_error_logged: ending.is_some(),
      error_log_count: error_count.load(Ordering::SeqCst) as i64,
      last_action: last_action.clone(),
    };
    if actual != row.state {
      return Err(Box::new(Divergence {
        run: run_name.to_string(),
        step: step_idx,
        action: row.action.clone(),
        expected: row.state.clone(),
        actual,
      }));
    }
  }
  Ok(())
}

/// The first step at which the real supervisor parts from a trace.
#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  /// The state the trace expects after the step.
  expected: Observed,
  /// The state the real supervisor shows after the step.
  actual: Observed,
}

/// How the harness builds the supervisor of a run.
#[derive(Clone, Copy, Debug)]
enum Construction {
  /// `Behaviors::supervise(behavior).on_failure::<E>(strategy)`.
  Supervise,
  /// `behavior.on_failure::<E>(strategy)`, the chained form.
  Chained,
}

fn replay_run(run_name: &str, rows: &[Row]) -> Result<(), Box<Divergence>> {
  replay_run_with(run_name, rows, Construction::Supervise)
}

fn replay_run_with(run_name: &str, rows: &[Row], construction: Construction) -> Result<(), Box<Divergence>> {
  let first = rows.first().unwrap_or_else(|| panic!("{run_name}: empty trace"));
  if rows.iter().any(|row| row.action.starts_with("failOnBypassedMessage(")) {
    return replay_live_bypassed_run(run_name, rows, construction);
  }
  if first.state.strategy == "Stop" && first.state.catcher_enabled {
    return replay_live_stop_run(run_name, rows, construction);
  }
  let mut harness = ReplayHarness::init(
    &first.state.strategy,
    &first.state.target_err,
    first.state.max_restarts,
    first.state.stop_children,
    first.state.catcher_enabled,
    construction,
  );
  for (step_idx, row) in rows.iter().enumerate() {
    harness.apply_action(&row.action);
    let actual = harness.observe();
    if actual != row.state {
      return Err(Box::new(Divergence {
        run: run_name.to_string(),
        step: step_idx,
        action: row.action.clone(),
        expected: row.state.clone(),
        actual,
      }));
    }
  }
  Ok(())
}

/// The runs that are also replayed on a real `ActorTestKit`, where the
/// signals, the `Dropped` events and the termination travel the system's own
/// paths rather than the stubbed context's.
///
/// Every run is replayed on the stubbed context. On the real system:
///
/// | run | real system |
/// |---|---|
/// | `backoffStashOverflowPublishesInputTest`, `unownedSupervisorSignalReachesBehaviorTest`, `restartLimitOneStopsAtFirstStartFailureTest` | replayed step by step on a manual clock ([`replay_on_real_system`]) |
/// | `stopSupervisionSuppressesParentErrorLogTest` | replayed ([`replay_live_stop_run`]) |
/// | `bypassedMessageFailureRestartsTest` | replayed ([`replay_live_bypassed_run`]) |
/// | `unownedSignalWhileRestartingTest` | replayed step by step on a manual clock: the behavior schedules the unowned signal before it fails, and the clock lets it fire inside the backoff |
/// | `lastChildStoppedSetupFailureRetriesTest` | the order cannot be made: the test kit runs the actors on the test thread, so a child held in `PostStop` would hold the test, and the child's stop is delivered before the backoff timer's signal that a manual clock enqueues; covered by `supervision_spec`'s `stop_children_when_backoff*` cases and `supervision_regression_test`'s `live_restart_waits_for_the_child_a_failed_setup_spawned` |
/// | `noStdActorErrorRestartAndLimitTest` | the test kit's system always has a failure catcher; the limit is covered by `supervision_spec`'s `stop_when_restart_limit_is_hit` |
/// | `typeMismatchEscalatesTest` | `supervision_spec`'s `stop_when_unhandled_exception` |
/// | `backoffRestartAndResetTest` | `supervision_spec`'s `reset_exponential_backoff_count_after_reset_timeout` |
/// | `unlimitedStartFailureStopsTest` | `supervision_spec`'s `fail_instead_of_restart_when_deferred_factory_throws` |
/// | `restartWaitsForChildTest` | `supervision_spec`'s `stop_children_when_restarting` |
/// | `backoffStartRetryHitsMaxRestartsTest` | `supervision_regression_test`'s `live_backoff_setup_retry_stops_at_max_restarts` |
/// | `restartSetupFailureThenRecoveryTest` | `supervision_spec`'s `restart_with_limit_when_deferred_factory_throws` |
/// | `unlimitedRestartSetupFailurePropagatesTest` | `supervision_regression_test`'s `live_unlimited_restart_stops_when_the_restarted_setup_fails` |
const REAL_SYSTEM_RUNS: [&str; 4] = [
  "backoffStashOverflowPublishesInputTest",
  "unownedSupervisorSignalReachesBehaviorTest",
  "restartLimitOneStopsAtFirstStartFailureTest",
  "unownedSignalWhileRestartingTest",
];

/// The tick of the scheduler the manual clock advances.
const SCHEDULER_TICK: Duration = Duration::from_millis(10);
/// The backoff of the replayed `Backoff` supervisors, on the manual clock.
const LIVE_BACKOFF: Duration = Duration::from_millis(100);

/// A clock the replay advances by hand, so the backoff timer fires only when a
/// step says it does (as `timer_spec.rs` drives the scheduler).
#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Relaxed))
  }
}

impl ManualClock {
  fn elapse(&self, kit: &ActorTestKit, mut remaining: Duration) {
    let system = kit.system().classic();
    loop {
      while let TickOutcome::Advanced = system.advance_scheduler_tick() {}
      if remaining.is_zero() {
        break;
      }
      self.0.fetch_add(SCHEDULER_TICK.as_nanos() as u64, Ordering::Relaxed);
      remaining = remaining.saturating_sub(SCHEDULER_TICK);
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LiveCmd {
  FailA,
  Ping(i64),
  /// Has the behavior schedule, after this delay, a `ResetRestartCount` no
  /// supervisor owns.
  SendUnownedSignal(Duration),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum LiveEvent {
  Started(usize),
  Pong(i64),
  PreRestart,
  UnownedSignal,
}

fn dilated(duration: Duration) -> Duration {
  TestKitSettings::new().dilated(duration)
}

/// The type of the inputs that a full restart stash drops: the model's
/// `Dropped` carries an input of any type (`Supervision.scala:282-290`).
#[derive(Clone, Copy, Debug)]
enum Overflow {
  Command,
  /// A [`Bypassed`] that a classic actor sends.
  Bypassed,
}

/// Replays `rows` on a real `ActorTestKit`, step by step: what the model says
/// a step does must be observed on the system, and what it says a step does
/// not do must not be. A step that parts from the model fails the test there.
/// The inputs that overflow the restart stash are of the type `overflow`.
fn replay_on_real_system(run_name: &str, rows: &[Row], overflow: Overflow) {
  let first = &rows.first().unwrap_or_else(|| panic!("{run_name}: empty trace")).state;
  let clock = Arc::new(ManualClock::default());
  let kit = ActorTestKit::with_setup(
    "TypedSupervisionRealSystemMbt",
    ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
  );
  let system = kit.system().classic().downgrade();
  let events = kit.create_test_probe::<LiveEvent>();
  let dropped = kit.create_dropped_message_probe();
  let watcher = kit.create_test_probe::<()>();
  let fail_start = rows.iter().any(|row| row.action.starts_with("failOnStart("));
  let starts = Arc::new(AtomicUsize::new(0));
  let reply = events.actor_ref().clone();
  let inner = Behaviors::try_setup(move |_ctx| {
    let generation = starts.fetch_add(1, Ordering::SeqCst) + 1;
    reply.tell(LiveEvent::Started(generation));
    if fail_start {
      return Err(ActorError::from(ErrA));
    }
    let on_message = reply.clone();
    let on_signal = reply.clone();
    Ok(Behaviors::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<LiveCmd>, msg: LiveCmd| match msg {
        | LiveCmd::FailA => Err(ActorError::from(ErrA)),
        | LiveCmd::Ping(n) => {
          on_message.tell(LiveEvent::Pong(n));
          Ok(Behaviors::same())
        },
        | LiveCmd::SendUnownedSignal(delay) => {
          let unowned = SupervisorSignal::ResetRestartCount { current: 0, owner_id: u64::MAX };
          drop(ctx.schedule_supervisor_signal(delay, unowned));
          Ok(Behaviors::same())
        },
      },
      move |_ctx: &mut dyn ActorContext<LiveCmd>, signal: &Signal| {
        match signal {
          | Signal::PreRestart => on_signal.tell(LiveEvent::PreRestart),
          | Signal::Supervisor(_) => on_signal.tell(LiveEvent::UnownedSignal),
          | _ => {},
        }
        Ok(Behaviors::same())
      },
    ))
  });
  let strategy: SupervisorStrategy = match (first.strategy.as_str(), first.max_restarts) {
    | ("Backoff", max) => {
      let mut strategy =
        SupervisorStrategy::restart_with_backoff(LIVE_BACKOFF, LIVE_BACKOFF, 0.0).with_stash_capacity(2);
      if max > 0 {
        strategy = strategy.with_max_restarts(max as u32);
      }
      strategy.into()
    },
    | ("Restart", max) if max >= 0 => {
      SupervisorStrategy::restart().with_limit(max as u32, Duration::from_secs(60)).with_stash_capacity(2).into()
    },
    | (other, max) => panic!("{run_name}: no real-system replay for {other} with max {max}"),
  };
  let supervised: Behavior<LiveCmd> = match first.target_err.as_str() {
    | "ErrA" => inner.on_failure::<ErrA>(strategy),
    | other => panic!("{run_name}: no real-system replay for target {other}"),
  };
  let quiet = dilated(Duration::from_millis(20));
  let mut actor: Option<ActorRef<LiveCmd>> = None;
  let mut pings = 0;
  let mut previous = first.clone();
  for (step, row) in rows.iter().enumerate() {
    let at = format!("{run_name} step {step} ({}) with {overflow:?} overflow", row.action);
    let expected = &row.state;
    match row.action.as_str() {
      | init if init.starts_with("initWith(") => {},
      | "startOk" => {
        actor = Some(kit.spawn(supervised.clone()));
        assert_eq!(events.receive_message(), LiveEvent::Started(1), "{at}");
      },
      | start if start.starts_with("failOnStart(") => {
        let spawned = kit.spawn(supervised.clone());
        assert_eq!(events.receive_message(), LiveEvent::Started(1), "{at}");
        if expected.escalated {
          watcher.expect_terminated(&spawned);
        }
        assert_eq!(expected.restart_count, 0, "{at}: the replay covers a first start that is not restarted");
        actor = Some(spawned);
      },
      | fail if fail.starts_with("failOnMessage(\"ErrA\"") => {
        let target = actor.as_ref().expect("a started actor");
        if expected.phase == "WaitingRestart"
          && rows.get(step + 1).is_some_and(|next| next.action == "unownedSupervisorSignal")
        {
          // The next step's signal must fire inside the backoff, so the
          // behavior schedules it before it fails.
          target.tell(LiveCmd::SendUnownedSignal(LIVE_BACKOFF / 2));
        }
        target.tell(LiveCmd::FailA);
        if expected.pre_restart_count > previous.pre_restart_count {
          assert_eq!(events.receive_message(), LiveEvent::PreRestart, "{at}");
        }
      },
      | "receiveWhileRestarting" => {
        pings += 1;
        let target = actor.as_ref().expect("a started actor");
        match overflow {
          | Overflow::Bypassed if expected.dropped_count > previous.dropped_count => {
            let classic = target.classic_ref().expect("a local actor");
            classic.tell(Message::new(Bypassed), classic.no_sender());
          },
          | _ => target.tell(LiveCmd::Ping(pings)),
        }
        if expected.dropped_with_input > previous.dropped_with_input {
          let event = dropped.receive_message();
          match overflow {
            | Overflow::Command => {
              assert_eq!(event.with_message(|cmd: &LiveCmd| cmd.clone()), Some(LiveCmd::Ping(pings)), "{at}");
            },
            | Overflow::Bypassed => assert!(event.with_message(|_: &Bypassed| ()).is_some(), "{at}: the input itself"),
          }
        } else {
          dropped.expect_no_message_within(quiet);
        }
        events.expect_no_message_within(quiet);
      },
      | "scheduledRestartFired" => {
        system.run_until_idle();
        clock.elapse(&kit, LIVE_BACKOFF + SCHEDULER_TICK);
        assert_eq!(events.receive_message(), LiveEvent::Started(2), "{at}");
        for n in 1..=previous.stash_len {
          assert_eq!(events.receive_message(), LiveEvent::Pong(n), "{at}: the stash is replayed");
        }
      },
      | "unownedSupervisorSignal" => {
        if previous.phase == "Running" {
          actor.as_ref().expect("a started actor").tell(LiveCmd::SendUnownedSignal(SCHEDULER_TICK));
          system.run_until_idle();
          clock.elapse(&kit, SCHEDULER_TICK * 2);
        } else {
          // Fire the signal scheduled before the failure, inside the backoff.
          system.run_until_idle();
          clock.elapse(&kit, LIVE_BACKOFF / 2 + SCHEDULER_TICK);
        }
        if expected.unowned_signals_delivered > previous.unowned_signals_delivered {
          assert_eq!(events.receive_message(), LiveEvent::UnownedSignal, "{at}");
        } else {
          events.expect_no_message_within(quiet);
        }
      },
      | other => panic!("{at}: no real-system replay for {other}"),
    }
    if expected.phase == "Running" {
      events.expect_no_message_within(quiet);
    }
    previous = expected.clone();
  }
}

#[test]
fn typed_supervision_replays_selected_runs() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("typed_supervision_traces.json")).expect("parse positive traces");
  assert_eq!(traces.len(), 17, "expected 17 positive runs");
  for (run_name, rows) in &traces {
    for construction in [Construction::Supervise, Construction::Chained] {
      if let Err(divergence) = replay_run_with(run_name, rows, construction) {
        panic!("positive trace diverged with {construction:?}: {divergence:?}");
      }
    }
    if REAL_SYSTEM_RUNS.contains(&run_name.as_str()) {
      for overflow in [Overflow::Command, Overflow::Bypassed] {
        replay_on_real_system(run_name, rows, overflow);
      }
    }
  }
}

// Replays the only run of a broken model's fixture. The real supervisor must
// part from it at `step`, in the state of the correct model's run, and
// `differs` names how the broken model's state differs there.
fn rejects(mutant_json: &str, step: usize, action: &str, differs: impl Fn(&Observed, &Observed) -> bool) {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(mutant_json).expect("parse mutant trace");
  let positive: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("typed_supervision_traces.json")).expect("parse positive traces");
  assert_eq!(traces.len(), 1, "a mutant fixture has one run");
  let (name, rows) = traces.iter().next().expect("one mutant run");
  let divergence = *replay_run(name, rows).expect_err("the real supervisor must reject the mutant");
  assert_eq!((divergence.run.as_str(), divergence.step), (name.as_str(), step), "{divergence:?}");
  assert!(divergence.action.starts_with(action), "{divergence:?}");
  assert_eq!(divergence.actual, positive[name][step].state, "the real supervisor follows the correct model");
  assert!(differs(&divergence.expected, &divergence.actual), "{divergence:?}");
}

#[test]
fn typed_supervision_rejects_mismatched_type_caught_mutant() {
  // The mutant catches an error of another type; the real supervisor escalates it.
  rejects(
    include_str!("typed_supervision_mismatched_type_caught_traces.json"),
    3,
    "failOnMessage(",
    |expected, actual| expected.phase != actual.phase && !expected.escalated && actual.escalated,
  );
}

#[test]
fn typed_supervision_rejects_restart_before_children_stop_mutant() {
  // The mutant restarts before the children stop; the real supervisor waits for them.
  rejects(
    include_str!("typed_supervision_restart_before_children_stop_traces.json"),
    3,
    "failOnMessage(",
    |expected, actual| expected.phase != actual.phase,
  );
}

#[test]
fn typed_supervision_rejects_unlimited_start_restart_loops_mutant() {
  // The mutant restarts on a start failure without a limit; the real supervisor stops.
  rejects(
    include_str!("typed_supervision_unlimited_start_restart_loops_traces.json"),
    1,
    "failOnStart(",
    |expected, actual| !expected.escalated && actual.escalated,
  );
}

#[test]
fn typed_supervision_rejects_parent_logs_typed_actor_failed_mutant() {
  // The mutant has the parent log the failure of a stopped typed actor; the real parent does not.
  rejects(
    include_str!("typed_supervision_parent_logs_typed_actor_failed_traces.json"),
    2,
    "failOnMessage(",
    |expected, actual| expected.parent_error_logged && !actual.parent_error_logged,
  );
}

#[test]
fn typed_supervision_rejects_dropped_without_input_mutant() {
  // The mutant publishes Dropped without the input; the real supervisor carries it.
  rejects(
    include_str!("typed_supervision_dropped_without_input_traces.json"),
    5,
    "receiveWhileRestarting",
    |expected, actual| expected.dropped_with_input < actual.dropped_with_input,
  );
}

#[test]
fn typed_supervision_rejects_bypassed_message_unsupervised_mutant() {
  // The mutant lets a failure on a message of another type stop the actor; the real supervisor
  // restarts it.
  rejects(
    include_str!("typed_supervision_bypassed_message_unsupervised_traces.json"),
    2,
    "failOnBypassedMessage(",
    |expected, actual| expected.escalated && !actual.escalated,
  );
}

#[test]
fn typed_supervision_rejects_unowned_signal_swallowed_mutant() {
  // The mutant drops the unowned signal; the real behavior counts it.
  rejects(
    include_str!("typed_supervision_unowned_signal_swallowed_traces.json"),
    2,
    "unownedSupervisorSignal",
    |expected, actual| expected.unowned_signals_delivered < actual.unowned_signals_delivered,
  );
}

#[test]
fn typed_supervision_rejects_start_limit_counts_from_zero_mutant() {
  // The mutant restarts after the first start failure; the real supervisor stops.
  rejects(
    include_str!("typed_supervision_start_limit_counts_from_zero_traces.json"),
    1,
    "failOnStart(",
    |expected, actual| !expected.escalated && actual.escalated,
  );
}

#[test]
fn typed_supervision_rejects_unlimited_chain_restarts_mutant() {
  // The mutant restarts again when the restarted setup fails; the real
  // supervisor of unlimited restarts propagates.
  rejects(
    include_str!("typed_supervision_unlimited_chain_restarts_traces.json"),
    2,
    "failOnMessageWithFailingRestart(",
    |expected, actual| !expected.escalated && actual.escalated,
  );
}

const SUPERVISION_SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_supervision_contract.qnt";

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SetupUnstashObservation {
  phase: String,
  restart_count: i64,
  pre_restart_count: i64,
  error_log_count: i64,
  last_action: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(from = "SetupUnstashObservation")]
struct SetupUnstashSnapshot {
  state: SetupUnstashObservation,
  runtime: Option<(String, SetupUnstashMismatch)>,
}

type SetupUnstashMismatch = Rc<RefCell<Option<SetupUnstashDivergence>>>;

#[derive(Debug, PartialEq, Eq)]
struct SetupUnstashDivergence {
  action: String,
  model_pre_restart_count: i64,
  actual_pre_restart_count: i64,
  model_error_log_count: i64,
  actual_error_log_count: i64,
}

impl From<SetupUnstashObservation> for SetupUnstashSnapshot {
  fn from(state: SetupUnstashObservation) -> Self {
    Self { state, runtime: None }
  }
}

impl PartialEq for SetupUnstashSnapshot {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      mismatch.borrow_mut().get_or_insert(SetupUnstashDivergence {
        action: action.clone(),
        model_pre_restart_count: model.state.pre_restart_count,
        actual_pre_restart_count: actual.state.pre_restart_count,
        model_error_log_count: model.state.error_log_count,
        actual_error_log_count: actual.state.error_log_count,
      });
    }
    false
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SetupUnstashMode {
  Succeed,
  FailUnstash { pre_restart_fails: bool },
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SetupUnstashCmd {
  FailA,
  FailInUnstash,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum SetupUnstashEvent {
  Started(usize),
  PreRestart,
  RetainedPreRestart,
}

struct SetupUnstashSession {
  kit: ActorTestKit,
  clock: Arc<ManualClock>,
  events: TestProbe<SetupUnstashEvent>,
  watcher: TestProbe<()>,
  mode: Arc<Mutex<SetupUnstashMode>>,
  starts: Arc<AtomicUsize>,
  pre_restart_count: Arc<AtomicUsize>,
  actor: Option<ActorRef<SetupUnstashCmd>>,
  phase: String,
  restart_count: i64,
  error_log_count: i64,
  last_action: String,
}

impl SetupUnstashSession {
  fn new() -> Self {
    let clock = Arc::new(ManualClock::default());
    let kit = ActorTestKit::with_setup(
      "TypedSupervisionSetupUnstashMbt",
      ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())),
    );
    let events = kit.create_test_probe::<SetupUnstashEvent>();
    let watcher = kit.create_test_probe::<()>();
    Self {
      kit,
      clock,
      events,
      watcher,
      mode: Arc::new(Mutex::new(SetupUnstashMode::Succeed)),
      starts: Arc::new(AtomicUsize::new(0)),
      pre_restart_count: Arc::new(AtomicUsize::new(0)),
      actor: None,
      phase: "Starting".to_owned(),
      restart_count: 0,
      error_log_count: 0,
      last_action: "init".to_owned(),
    }
  }

  fn build_behavior(&self) -> Behavior<SetupUnstashCmd> {
    let mode = Arc::clone(&self.mode);
    let starts = Arc::clone(&self.starts);
    let pre_restart_count = Arc::clone(&self.pre_restart_count);
    let reply = self.events.actor_ref().clone();
    let inner = Behaviors::with_stash(4, move |stash| {
      let mode = Arc::clone(&mode);
      let starts = Arc::clone(&starts);
      let pre_restart_count = Arc::clone(&pre_restart_count);
      let reply = reply.clone();
      Behaviors::try_setup(move |ctx| {
        let generation = starts.fetch_add(1, Ordering::SeqCst) + 1;
        let current_mode = *mode.lock().expect("lock setup mode");
        match current_mode {
          | SetupUnstashMode::Succeed => {
            reply.tell(SetupUnstashEvent::Started(generation));
            let on_signal_reply = reply.clone();
            let on_signal_count = Arc::clone(&pre_restart_count);
            Ok(Behaviors::try_receive_with_signal(
              move |_ctx, msg: SetupUnstashCmd| match msg {
                | SetupUnstashCmd::FailA | SetupUnstashCmd::FailInUnstash => Err(ActorError::from(ErrA)),
              },
              move |_ctx, signal| {
                if matches!(signal, Signal::PreRestart) {
                  on_signal_count.fetch_add(1, Ordering::SeqCst);
                  on_signal_reply.tell(SetupUnstashEvent::PreRestart);
                }
                Ok(Behaviors::same())
              },
            ))
          },
          | SetupUnstashMode::FailUnstash { pre_restart_fails } => {
            stash.stash(SetupUnstashCmd::FailInUnstash);
            let on_signal_reply = reply.clone();
            let on_signal_count = Arc::clone(&pre_restart_count);
            let retained = Behaviors::try_receive_with_signal(
              move |_ctx, msg: SetupUnstashCmd| match msg {
                | SetupUnstashCmd::FailA | SetupUnstashCmd::FailInUnstash => Err(ActorError::from(ErrA)),
              },
              move |_ctx, signal| {
                if matches!(signal, Signal::PreRestart) {
                  on_signal_count.fetch_add(1, Ordering::SeqCst);
                  on_signal_reply.tell(SetupUnstashEvent::RetainedPreRestart);
                  if pre_restart_fails {
                    return Err(ActorError::from(ErrB));
                  }
                }
                Ok(Behaviors::same())
              },
            );
            stash.try_unstash_all(ctx, retained)
          },
        }
      })
    });
    let strategy = SupervisorStrategy::restart_with_backoff(LIVE_BACKOFF, LIVE_BACKOFF, 0.0)
      .with_max_restarts(2)
      .with_stop_children(false);
    Behaviors::supervise(inner).on_failure::<ErrA>(strategy)
  }

  fn start_ok(&mut self) {
    *self.mode.lock().expect("lock setup mode") = SetupUnstashMode::Succeed;
    let actor = self.kit.spawn(self.build_behavior());
    assert_eq!(self.events.receive_message(), SetupUnstashEvent::Started(1));
    self.actor = Some(actor);
    self.phase = "Running".to_owned();
    self.last_action = "startOk".to_owned();
  }

  fn fail_on_message_err_a(&mut self) {
    let target = self.actor.as_ref().expect("actor started before failOnMessageErrA").clone();
    let observed_errors = Arc::new(AtomicUsize::new(0));
    let observed_c = Arc::clone(&observed_errors);
    LoggingTestKit::custom(move |event| {
      if event.level() == LogLevel::Error {
        observed_c.fetch_add(1, Ordering::SeqCst);
        return true;
      }
      false
    })
    .with_occurrences(1)
    .with_check_excess(false)
    .expect(self.kit.system(), || {
      target.tell(SetupUnstashCmd::FailA);
      if self.restart_count < 2 {
        assert_eq!(self.events.receive_message(), SetupUnstashEvent::PreRestart);
      } else {
        self.watcher.expect_terminated(&target);
      }
      self.kit.system().classic().downgrade().run_until_idle();
    });
    self.error_log_count += observed_errors.load(Ordering::SeqCst) as i64;
    if self.restart_count < 2 {
      self.restart_count += 1;
      self.phase = "WaitingRestart".to_owned();
      self.last_action = "failPrepareRestart".to_owned();
    } else {
      self.phase = "Failed".to_owned();
      self.last_action = "failBackoffLimitFailed".to_owned();
    }
  }

  fn scheduled_restart_setup_unstash_failed(&mut self, pre_restart_fails: bool) {
    *self.mode.lock().expect("lock setup mode") = SetupUnstashMode::FailUnstash { pre_restart_fails };
    let target = self.actor.as_ref().expect("actor started before setup unstash failure").clone();
    let will_hit_limit = self.restart_count >= 2;
    let observed_errors = Arc::new(AtomicUsize::new(0));
    let observed_c = Arc::clone(&observed_errors);
    let expected_min = if !will_hit_limit && pre_restart_fails { 2 } else { 1 };
    LoggingTestKit::custom(move |event| {
      if event.level() == LogLevel::Error {
        observed_c.fetch_add(1, Ordering::SeqCst);
        return true;
      }
      false
    })
    .with_occurrences(expected_min)
    .with_check_excess(false)
    .expect(self.kit.system(), || {
      self.kit.system().classic().downgrade().run_until_idle();
      self.clock.elapse(&self.kit, LIVE_BACKOFF + SCHEDULER_TICK);
      if will_hit_limit {
        self.watcher.expect_terminated(&target);
      } else {
        assert_eq!(self.events.receive_message(), SetupUnstashEvent::RetainedPreRestart);
      }
      self.kit.system().classic().downgrade().run_until_idle();
    });
    self.error_log_count += observed_errors.load(Ordering::SeqCst) as i64;
    if will_hit_limit {
      self.phase = "Failed".to_owned();
      self.last_action = "scheduledRestartSetupLimitFailed".to_owned();
    } else {
      self.restart_count += 1;
      self.phase = "WaitingRestart".to_owned();
      self.last_action = "scheduledRestartSetupUnstashRetry".to_owned();
    }
  }

  fn scheduled_restart_fired(&mut self) {
    *self.mode.lock().expect("lock setup mode") = SetupUnstashMode::Succeed;
    let expected_gen = self.starts.load(Ordering::SeqCst) + 1;
    self.kit.system().classic().downgrade().run_until_idle();
    self.clock.elapse(&self.kit, LIVE_BACKOFF + SCHEDULER_TICK);
    assert_eq!(self.events.receive_message(), SetupUnstashEvent::Started(expected_gen));
    self.phase = "Running".to_owned();
    self.last_action = "scheduledRestartComplete".to_owned();
  }
}

impl Drop for SetupUnstashSession {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct SetupUnstashDriver {
  session: Option<SetupUnstashSession>,
  action: String,
  mismatch: SetupUnstashMismatch,
}

impl State<SetupUnstashDriver> for SetupUnstashSnapshot {
  fn from_driver(driver: &SetupUnstashDriver) -> QuintResult<Self> {
    let session = driver.session.as_ref().expect("init before state");
    Ok(Self {
      state: SetupUnstashObservation {
        phase: session.phase.clone(),
        restart_count: session.restart_count,
        pre_restart_count: session.pre_restart_count.load(Ordering::SeqCst) as i64,
        error_log_count: session.error_log_count,
        last_action: session.last_action.clone(),
      },
      runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))),
    })
  }
}

impl ReplayDriver for SetupUnstashDriver {
  type State = SetupUnstashSnapshot;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.action.clear();
    self.action.push_str(step.action_taken());
    match step.action_taken() {
      | "initSetupUnstash" => self.session = Some(SetupUnstashSession::new()),
      | "startOk" => self.session.as_mut().expect("init").start_ok(),
      | "failOnMessageErrA" => self.session.as_mut().expect("init").fail_on_message_err_a(),
      | "scheduledRestartSetupUnstashFailedOk" => {
        self.session.as_mut().expect("init").scheduled_restart_setup_unstash_failed(false);
      },
      | "scheduledRestartSetupUnstashFailedPreRestartFails" => {
        self.session.as_mut().expect("init").scheduled_restart_setup_unstash_failed(true);
      },
      | "scheduledRestartFired" => self.session.as_mut().expect("init").scheduled_restart_fired(),
      | "idleAfterTerminal" => {},
      | other => return Err(io::Error::other(format!("unexpected setup-unstash action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for SetupUnstashDriver {
  type State = SetupUnstashSnapshot;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn run_setup_unstash_mbt(
  spec: &str,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: SetupUnstashDriver,
) -> QuintResult {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: Some("typed_supervision".to_owned()),
    init: Some("initSetupUnstash".to_owned()),
    step: Some("stepSetupUnstash".to_owned()),
    max_samples: Some(max_samples),
    max_steps: Some(max_steps),
    seed: seed.to_owned(),
  };
  if spec == SUPERVISION_SPEC && ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config { test_name: "typed_supervision_setup_unstash".to_owned(), gen_config }),
      driver,
    )
  } else {
    run_test(driver, Config { test_name: "typed_supervision_setup_unstash".to_owned(), gen_config })
  }
}

fn replay_setup_unstash_mutant(
  cache_entry: &str,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  from: &str,
  to: &str,
) -> SetupUnstashDivergence {
  let source = fs::read_to_string(SUPERVISION_SPEC).expect("read typed_supervision_contract.qnt");
  assert!(source.contains(from), "mutant target `{from}` not found in {SUPERVISION_SPEC}");
  let driver = SetupUnstashDriver::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), cache_entry, driver)
      .expect_err("mutant must diverge from runtime")
  } else {
    let temp = tempfile::TempDir::new().expect("create temp dir for supervision mutant");
    let path = temp.path().join("typed_supervision_contract.qnt");
    let path_str = path.to_string_lossy().into_owned();
    fs::write(&path, source.replace(from, to)).expect("write supervision mutant");
    run_setup_unstash_mbt(&path_str, seed, max_samples, max_steps, driver)
      .expect_err("mutant must diverge from runtime")
  };
  let err_text = format!("{error:#}");
  assert!(
    err_text.to_ascii_lowercase().contains("state invariant failed"),
    "mutant `{from}` -> `{to}` must fail state invariant: {err_text}"
  );
  let recorded = mismatch.borrow_mut().take();
  recorded.expect("mutant must record a concrete state divergence")
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn typed_supervision_setup_unstash_matches_quint() {
  run_setup_unstash_mbt(SUPERVISION_SPEC, "0x2878", 5, 8, SetupUnstashDriver::default())
    .expect("setup-unstash failure matches typed_supervision_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn typed_supervision_rejects_missing_setup_unstash_pre_restart() {
  let divergence = replay_setup_unstash_mutant(
    "typed_supervision_contract/mutant/missing_setup_unstash_pre_restart",
    "0x2878",
    5,
    8,
    "pure def setupUnstashSignalsPreRestart: bool = true",
    "pure def setupUnstashSignalsPreRestart: bool = false",
  );
  assert!(
    divergence.action == "scheduledRestartSetupUnstashFailedOk"
      || divergence.action == "scheduledRestartSetupUnstashFailedPreRestartFails",
    "setup-unstash mutant must diverge on scheduledRestartSetupUnstashFailed*, got {}",
    divergence.action
  );
  assert_eq!(
    divergence.actual_pre_restart_count,
    divergence.model_pre_restart_count + 1,
    "runtime delivers PreRestart to retained behavior while mutant omits it: {divergence:?}"
  );
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RestartSignalsObservation {
  phase: String,
  restart_count: i64,
  stash_len: i64,
  dropped_count: i64,
  dropped_with_input: i64,
  deferred_signals_stashed: i64,
  deferred_signals_delivered: i64,
  unexpected_own_restart_failed: bool,
  escalated: bool,
  last_action: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(from = "RestartSignalsObservation")]
struct RestartSignalsSnapshot {
  state: RestartSignalsObservation,
  runtime: Option<(String, RestartSignalsMismatch)>,
}

type RestartSignalsMismatch = Rc<RefCell<Option<RestartSignalsDivergence>>>;

#[derive(Debug, PartialEq, Eq)]
struct RestartSignalsDivergence {
  action: String,
  model: RestartSignalsObservation,
  actual: RestartSignalsObservation,
}

impl From<RestartSignalsObservation> for RestartSignalsSnapshot {
  fn from(state: RestartSignalsObservation) -> Self {
    Self { state, runtime: None }
  }
}

impl PartialEq for RestartSignalsSnapshot {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      mismatch.borrow_mut().get_or_insert(RestartSignalsDivergence {
        action: action.clone(),
        model: model.state.clone(),
        actual: actual.state.clone(),
      });
    }
    false
  }
}

struct RestartSignalsSession {
  behavior: Behavior<Cmd>,
  ctx: ReplayContext,
  phase: String,
  restart_count: i64,
  stash_len: i64,
  deferred_signals_stashed: i64,
  deferred_signals_delivered: Arc<AtomicUsize>,
  expect_failure_pre_restart: Arc<AtomicBool>,
  deferred_sent_count: usize,
  last_own_scheduled_restart: Option<SupervisorSignal>,
  unexpected_own_restart_failed: bool,
  escalated: bool,
  last_action: String,
}

impl RestartSignalsSession {
  fn new() -> Self {
    let timers_active = Arc::new(AtomicBool::new(false));
    let deferred_signals_delivered = Arc::new(AtomicUsize::new(0));
    let expect_failure_pre_restart = Arc::new(AtomicBool::new(false));
    let delivered_c = Arc::clone(&deferred_signals_delivered);
    let expect_c = Arc::clone(&expect_failure_pre_restart);

    let inner = Behaviors::setup(move |_ctx| {
      let delivered_sig = Arc::clone(&delivered_c);
      let expect_sig = Arc::clone(&expect_c);
      Behaviors::try_receive_with_signal(
        |_ctx: &mut dyn ActorContext<Cmd>, msg: Cmd| match msg {
          | Cmd::FailA => Err(ActorError::from(ErrA)),
          | _ => Ok(Behaviors::same()),
        },
        move |_ctx: &mut dyn ActorContext<Cmd>, sig: &Signal| {
          match sig {
            | Signal::PostStop => {
              delivered_sig.fetch_add(1, Ordering::SeqCst);
            },
            | Signal::PreRestart => {
              if !expect_sig.swap(false, Ordering::SeqCst) {
                delivered_sig.fetch_add(1, Ordering::SeqCst);
              }
            },
            | _ => {},
          }
          Ok(Behaviors::same())
        },
      )
    });

    let strategy = SupervisorStrategy::restart_with_backoff(Duration::from_millis(10), Duration::from_millis(100), 0.0)
      .with_max_restarts(2)
      .with_stop_children(false)
      .with_stash_capacity(2);
    let behavior = Behaviors::supervise(inner).on_failure::<ErrA>(strategy);

    Self {
      behavior,
      ctx: ReplayContext::new(timers_active),
      phase: "Starting".to_owned(),
      restart_count: 0,
      stash_len: 0,
      deferred_signals_stashed: 0,
      deferred_signals_delivered,
      expect_failure_pre_restart,
      deferred_sent_count: 0,
      last_own_scheduled_restart: None,
      unexpected_own_restart_failed: false,
      escalated: false,
      last_action: "init".to_owned(),
    }
  }

  fn start_ok(&mut self) {
    let started = self.behavior.clone().start(&mut self.ctx).expect("startOk must succeed");
    self.behavior = started.validate_as_initial();
    self.phase = "Running".to_owned();
    self.last_action = "startOk".to_owned();
  }

  fn fail_on_message_err_a(&mut self) {
    if self.restart_count < 2 {
      self.expect_failure_pre_restart.store(true, Ordering::SeqCst);
    }
    let next =
      self.behavior.interpret_message(&mut self.ctx, Cmd::FailA).expect("backoff handles ErrA").into_behavior();
    self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canonicalize after fail");
    if !self.behavior.is_alive() {
      self.phase = "Failed".to_owned();
      self.last_action = "failBackoffLimitFailed".to_owned();
    } else {
      self.restart_count += 1;
      self.phase = "WaitingRestart".to_owned();
      self.last_action = "failPrepareRestart".to_owned();
    }
  }

  fn receive_deferred_signal_while_restarting(&mut self) {
    let signal = if self.deferred_sent_count.is_multiple_of(2) { Signal::PostStop } else { Signal::PreRestart };
    self.deferred_sent_count += 1;
    let before_dropped = self.ctx.dropped_count;
    let next = self.behavior.interpret_signal(&mut self.ctx, &signal).expect("stash deferred signal");
    self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canonicalize after deferred signal");
    if self.ctx.dropped_count > before_dropped {
      self.last_action = "dropOverflowDeferredSignal".to_owned();
    } else {
      self.stash_len += 1;
      self.deferred_signals_stashed += 1;
      self.last_action = "stashDeferredSignal".to_owned();
    }
  }

  fn scheduled_restart_fired(&mut self) {
    let sig = self.ctx.scheduled_restart.take().expect("scheduled_restart must be pending");
    self.last_own_scheduled_restart = Some(sig);
    let next = self.behavior.interpret_supervisor_signal(&mut self.ctx, sig).expect("scheduledRestartFired");
    self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canonicalize after restart");
    self.stash_len = 0;
    self.deferred_signals_stashed = 0;
    self.phase = "Running".to_owned();
    self.last_action = "scheduledRestartComplete".to_owned();
  }

  fn unexpected_own_scheduled_restart(&mut self) {
    let sig = self.last_own_scheduled_restart.expect("own ScheduledRestart captured from prior restart");
    match self.behavior.interpret_supervisor_signal(&mut self.ctx, sig) {
      | Err(error) => {
        assert!(error.is::<RestartSupervisorError>(), "expected RestartSupervisorError, got {error:?}");
        assert!(
          error.to_string().contains("Unexpected ScheduledRestart when restart not in progress"),
          "unexpected error message: {error}"
        );
        self.phase = "Stopped".to_owned();
        self.escalated = true;
        self.unexpected_own_restart_failed = true;
        self.last_action = "unexpectedOwnScheduledRestartFailed".to_owned();
      },
      | Ok(next) => {
        self.behavior = next.canonicalize(&self.behavior, &mut self.ctx).expect("canonicalize after ignored signal");
        self.unexpected_own_restart_failed = false;
        self.last_action = "unexpectedOwnScheduledRestartIgnored".to_owned();
      },
    }
  }

  fn observe(&self) -> RestartSignalsObservation {
    RestartSignalsObservation {
      phase: self.phase.clone(),
      restart_count: self.restart_count,
      stash_len: self.stash_len,
      dropped_count: self.ctx.dropped_count as i64,
      dropped_with_input: self.ctx.dropped_with_input as i64,
      deferred_signals_stashed: self.deferred_signals_stashed,
      deferred_signals_delivered: self.deferred_signals_delivered.load(Ordering::SeqCst) as i64,
      unexpected_own_restart_failed: self.unexpected_own_restart_failed,
      escalated: self.escalated,
      last_action: self.last_action.clone(),
    }
  }
}

#[derive(Default)]
struct RestartSignalsDriver {
  session: Option<RestartSignalsSession>,
  action: String,
  mismatch: RestartSignalsMismatch,
}

impl State<RestartSignalsDriver> for RestartSignalsSnapshot {
  fn from_driver(driver: &RestartSignalsDriver) -> QuintResult<Self> {
    let session = driver.session.as_ref().expect("init before state");
    Ok(Self { state: session.observe(), runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))) })
  }
}

impl ReplayDriver for RestartSignalsDriver {
  type State = RestartSignalsSnapshot;

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.action.clear();
    self.action.push_str(step.action_taken());
    match step.action_taken() {
      | "initRestartSignals" => self.session = Some(RestartSignalsSession::new()),
      | "startOk" => self.session.as_mut().expect("init").start_ok(),
      | "failOnMessageErrA" => self.session.as_mut().expect("init").fail_on_message_err_a(),
      | "receiveDeferredSignalWhileRestarting" => {
        self.session.as_mut().expect("init").receive_deferred_signal_while_restarting();
      },
      | "scheduledRestartFired" => self.session.as_mut().expect("init").scheduled_restart_fired(),
      | "unexpectedOwnScheduledRestart" => self.session.as_mut().expect("init").unexpected_own_scheduled_restart(),
      | "idleAfterTerminal" => {},
      | other => return Err(io::Error::other(format!("unexpected restart-signals action {other}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RestartSignalsDriver {
  type State = RestartSignalsSnapshot;

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn run_restart_signals_mbt(
  spec: &str,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  driver: RestartSignalsDriver,
) -> QuintResult {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: Some("typed_supervision".to_owned()),
    init: Some("initRestartSignals".to_owned()),
    step: Some("stepRestartSignals".to_owned()),
    max_samples: Some(max_samples),
    max_steps: Some(max_steps),
    seed: seed.to_owned(),
  };
  if spec == SUPERVISION_SPEC && ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_config(
      env!("CARGO_MANIFEST_DIR"),
      &(Config { test_name: "typed_supervision_restart_signals".to_owned(), gen_config }),
      driver,
    )
  } else {
    run_test(driver, Config { test_name: "typed_supervision_restart_signals".to_owned(), gen_config })
  }
}

fn replay_restart_signals_mutant(
  cache_entry: &str,
  seed: &str,
  max_samples: usize,
  max_steps: usize,
  from: &str,
  to: &str,
) -> RestartSignalsDivergence {
  let source = fs::read_to_string(SUPERVISION_SPEC).expect("read typed_supervision_contract.qnt");
  assert!(source.contains(from), "mutant target `{from}` not found in {SUPERVISION_SPEC}");
  let driver = RestartSignalsDriver::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
    ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), cache_entry, driver)
      .expect_err("mutant must diverge from runtime")
  } else {
    let temp = tempfile::TempDir::new().expect("create temp dir for supervision mutant");
    let path = temp.path().join("typed_supervision_contract.qnt");
    let path_str = path.to_string_lossy().into_owned();
    fs::write(&path, source.replace(from, to)).expect("write supervision mutant");
    run_restart_signals_mbt(&path_str, seed, max_samples, max_steps, driver)
      .expect_err("mutant must diverge from runtime")
  };
  let err_text = format!("{error:#}");
  assert!(
    err_text.to_ascii_lowercase().contains("state invariant failed"),
    "mutant `{from}` -> `{to}` must fail state invariant: {err_text}"
  );
  let recorded = mismatch.borrow_mut().take();
  recorded.expect("mutant must record a concrete state divergence")
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn typed_supervision_restart_signals_matches_quint() {
  run_restart_signals_mbt(SUPERVISION_SPEC, "0x2818", 12, 8, RestartSignalsDriver::default())
    .expect("restart signals lifecycle matches typed_supervision_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn typed_supervision_rejects_early_deferred_signal_delivery() {
  let divergence = replay_restart_signals_mutant(
    "typed_supervision_contract/mutant/early_deferred_signal_delivery",
    "0x2818",
    12,
    8,
    "pure def deferredSignalsStashedDuringRestart: bool = true",
    "pure def deferredSignalsStashedDuringRestart: bool = false",
  );
  assert_eq!(
    divergence.action, "receiveDeferredSignalWhileRestarting",
    "deferred-signal mutant must diverge on receiveDeferredSignalWhileRestarting: {divergence:?}"
  );
  assert_eq!(
    divergence.actual.deferred_signals_stashed,
    divergence.model.deferred_signals_stashed + 1,
    "runtime stashes deferred signals while mutant forwards them early: {divergence:?}"
  );
  assert_eq!(
    divergence.actual.deferred_signals_delivered + 1,
    divergence.model.deferred_signals_delivered,
    "runtime delays delivery until restart completes while mutant delivers immediately: {divergence:?}"
  );
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn typed_supervision_rejects_ignored_unexpected_own_scheduled_restart() {
  let divergence = replay_restart_signals_mutant(
    "typed_supervision_contract/mutant/ignored_unexpected_own_scheduled_restart",
    "0x2818",
    12,
    8,
    "pure def unexpectedOwnRestartFails: bool = true",
    "pure def unexpectedOwnRestartFails: bool = false",
  );
  assert_eq!(
    divergence.action, "unexpectedOwnScheduledRestart",
    "unexpected-own-restart mutant must diverge on unexpectedOwnScheduledRestart: {divergence:?}"
  );
  assert!(
    divergence.actual.unexpected_own_restart_failed && !divergence.model.unexpected_own_restart_failed,
    "runtime fails with RestartSupervisorError while mutant ignores unexpected own ScheduledRestart: {divergence:?}"
  );
  assert_eq!(divergence.actual.phase, "Stopped");
  assert_eq!(divergence.model.phase, "Running");
}
