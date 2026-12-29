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

//! The signals of a supervisor's timers reach its actor as messages do.
//!
//! Pekko sends `ScheduledRestart` and `ResetRestartCount` with `scheduleOnce`
//! and drops the handle (`Supervision.scala:386,403`), so they wait in the
//! mailbox behind the messages that came before, and none is cancelled.
//! Pekko's `SupervisionSpec` has no case for either.

use std::{
  any::{Any, TypeId},
  convert::Infallible,
  mem,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::SuppressedDeadLetter,
    scheduler::{Cancellable, TaskExecutor},
    supervision::{ActorError, FailureCause},
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{
    BackoffSupervisorStrategy, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal,
    SupervisorStrategy,
  },
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::{
    context::erased::RewrapBehaviorFn,
    supervision::{RestartSupervisorError, SupervisorSignal},
  },
  logging::{ActorLogger, LogLevel},
  props::Props,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, behavior_test_kit::stubbed::StubbedActorContext, ManualTime, TestError,
};

const BACKOFF: Duration = Duration::from_millis(100);
/// Shortly before a timer that is set at the same time and lasts `BACKOFF`.
const AHEAD: Duration = Duration::from_millis(99);

type Log = Arc<Mutex<Vec<&'static str>>>;

fn taken(log: &Log) -> Vec<&'static str> {
  mem::take(&mut *log.lock().expect("log"))
}

fn backoff() -> BackoffSupervisorStrategy {
  SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0).with_reset_backoff_after(BACKOFF)
}

/// Logs its starts and its messages, fails at `fail`, and has the scheduler
/// send it the word behind `later ` shortly before the next timer of its
/// supervisor ends.
fn logging(log: &Log, strategy: BackoffSupervisorStrategy, timeout: Option<Duration>) -> Behavior<&'static str> {
  let log = Arc::clone(log);
  Behaviors::setup(move |ctx: &mut dyn ActorContext<&'static str>| {
    log.lock().expect("log").push("started");
    if let Some(timeout) = timeout {
      ctx.set_receive_timeout(timeout, "timeout");
    }
    let log = Arc::clone(&log);
    Behaviors::try_receive(move |ctx: &mut dyn ActorContext<&'static str>, message: &'static str| {
      log.lock().expect("log").push(message);
      if let Some(word) = message.strip_prefix("later ") {
        let own = ctx.self_ref();
        drop(ctx.schedule_once(AHEAD, &own, word));
      }
      if message == "fail" {
        return Err(ActorError::from(TestError::new("fail")));
      }
      Ok(Behaviors::same())
    })
  })
  .on_failure::<TestError>(strategy)
}

struct Run {
  kit: ActorTestKit,
  time: ManualTime,
  log: Log,
  actor: ActorRef<&'static str>,
}

impl Run {
  fn start(name: &str, strategy: BackoffSupervisorStrategy, timeout: Option<Duration>) -> Self {
    let kit = ActorTestKit::with_setup(name, ManualTime::config());
    let time = ManualTime::from_system(kit.system());
    let log = Log::default();
    let actor = kit.spawn(logging(&log, strategy, timeout));
    let run = Self { kit, time, log, actor };
    run.pass(Duration::ZERO);
    assert_eq!(taken(&run.log), ["started"]);
    run
  }

  /// Moves the clock, which puts what is due into the mailbox in the order of
  /// time, and then runs the actor.
  fn pass(&self, amount: Duration) {
    self.time.time_passes(amount);
    self.time.time_passes(Duration::ZERO);
  }

  /// Sends the messages, and returns what the actor logged.
  fn tell(&self, messages: &[&'static str]) -> Vec<&'static str> {
    for message in messages {
      self.actor.tell(message);
    }
    self.pass(Duration::ZERO);
    taken(&self.log)
  }
}

// `Supervision.scala:282-296`
#[test]
fn a_message_ahead_of_the_end_of_the_backoff_is_dropped_when_the_stash_is_full() {
  let run = Run::start("ahead-of-restart", backoff().with_stash_capacity(1), None);
  let dropped = run.kit.create_dropped_message_probe();
  assert_eq!(run.tell(&["later second", "fail", "first"]), ["later second", "fail"]);

  run.pass(BACKOFF);

  assert_eq!(taken(&run.log), ["started", "first"]);
  assert_eq!(dropped.receive_message().with_message(|word: &&'static str| *word), Some("second"));
}

// `Supervision.scala:245-250,336-347`
#[test]
fn a_failure_ahead_of_the_reset_counts_with_the_old_restart_count() {
  let run = Run::start("ahead-of-reset", backoff().with_max_restarts(1), None);
  assert_eq!(run.tell(&["fail"]), ["fail"]);
  run.pass(BACKOFF);
  assert_eq!(run.tell(&["later fail"]), ["started", "later fail"]);

  run.pass(BACKOFF);
  run.pass(BACKOFF);

  assert_eq!(taken(&run.log), ["fail"], "the supervisor gives up at the second failure");
}

// `Supervision.scala:202-207,386,403`
#[test]
fn a_stop_during_the_second_backoff_leaves_the_signals_of_both_timers_to_the_dead_letters() {
  let run = Run::start("both-signals", backoff(), None);
  run.tell(&["fail"]);
  run.pass(BACKOFF);
  run.tell(&["fail"]);
  let suppressed = Log::default();
  let written = Arc::clone(&suppressed);
  let system = run.kit.system().classic();
  let listener = system.downgrade().function_ref("suppressed", move |_: Option<&ClassicActorRef>, _: Message| {
    written.lock().expect("log").push("suppressed");
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>()));

  run.kit.stop(&run.actor);
  run.pass(BACKOFF);

  assert_eq!(taken(&suppressed), ["suppressed", "suppressed"]);
}

// `ResetRestartCount` does not have `NotInfluenceReceiveTimeout`
// (`Supervision.scala:205-207`), so also an outdated one starts the timeout again.
#[test]
fn an_outdated_reset_starts_the_receive_timeout_again() {
  let run = Run::start("outdated-reset", backoff().with_reset_backoff_after(BACKOFF * 5 / 2), Some(BACKOFF * 2));
  run.tell(&["fail"]);
  run.pass(BACKOFF);
  // This start sets a reset that ends at 3.5 backoffs.
  assert_eq!(run.tell(&["fail"]), ["started", "fail"]);
  run.pass(BACKOFF);
  assert_eq!(taken(&run.log), ["started"], "at 2 backoffs, with a timeout that ends at 4");

  run.pass(BACKOFF * 8 / 5);
  run.pass(BACKOFF * 3 / 5);

  assert_eq!(taken(&run.log), Vec::<&str>::new(), "at 4.2 backoffs");
}

struct NoopLogger;

impl ActorLogger for NoopLogger {
  fn log(&self, _level: LogLevel, _message: &str, _cause: Option<FailureCause>, _marker: Option<&str>) {}

  fn is_enabled(&self, _level: LogLevel) -> bool {
    false
  }
}

struct SignalCaptureContext {
  inner: StubbedActorContext<&'static str>,
  logger: NoopLogger,
  scheduled_restart: Option<SupervisorSignal>,
}

impl SignalCaptureContext {
  fn new(name: &str) -> Self {
    Self { inner: StubbedActorContext::new(name), logger: NoopLogger, scheduled_restart: None }
  }
}

impl ActorContext<&'static str> for SignalCaptureContext {
  fn self_ref(&self) -> ActorRef<&'static str> {
    self.inner.self_ref()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.inner.execution_context()
  }

  fn current_behavior(&self) -> Behavior<&'static str> {
    self.inner.current_behavior()
  }

  fn on_unhandled(&mut self, message: &'static str) {
    self.inner.on_unhandled(message);
  }

  fn on_unhandled_empty(&mut self) {
    ActorContext::on_unhandled_empty(&mut self.inner);
  }

  fn send_to_dead_letters(&mut self, message: &'static str) {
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

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: &'static str) {
    self.inner.watch_ref_with(other, message);
  }

  fn watch_ref_with_any(&mut self, other: &ActorRef<Infallible>, message: &'static str) {
    self.inner.watch_ref_with_any(other, message);
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: &'static str) {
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

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    if matches!(signal, SupervisorSignal::ScheduledRestart { .. }) {
      self.scheduled_restart = Some(signal);
    }
    self.inner.schedule_supervisor_signal(delay, signal)
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<&'static str> {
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
    adapt: ErasedMessageAdapter<&'static str>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.spawn_message_adapter_erased(adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<&'static str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.message_adapter_erased(message_type, message_type_name, adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<&'static str>) {
    self.inner.ask_erased(request);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<&'static str>) {
    self.inner.pipe_to_self_erased(request);
  }
}

// `Supervision.scala:256-277,407-416`: while `restartingInProgress` is active,
// only `Terminated` of waiting children is consumed; all other signals
// (including `PostStop` and `PreRestart`) are stashed rather than forwarded to
// `target`, and then unstashed to the restarted behavior in FIFO order once
// `ScheduledRestart` completes the restart.
#[test]
fn post_stop_and_pre_restart_are_stashed_while_restart_is_in_progress() {
  let signals = Log::default();
  let observed = Arc::clone(&signals);
  let generation = Arc::new(AtomicUsize::new(0));
  let inner = Behaviors::setup(move |_ctx| {
    let gen = generation.fetch_add(1, Ordering::SeqCst) + 1;
    let observed = Arc::clone(&observed);
    Behaviors::try_receive_with_signal(
      |_ctx, message: &'static str| {
        if message == "fail" {
          return Err(ActorError::from(TestError::new("boom")));
        }
        Ok(Behaviors::same())
      },
      move |_ctx, signal| {
        match (gen, signal) {
          | (1, Signal::PreRestart) => observed.lock().expect("log").push("gen1:pre_restart"),
          | (1, Signal::PostStop) => observed.lock().expect("log").push("gen1:post_stop"),
          | (2, Signal::PreRestart) => observed.lock().expect("log").push("gen2:pre_restart"),
          | (2, Signal::PostStop) => observed.lock().expect("log").push("gen2:post_stop"),
          | _ => {},
        }
        Ok(Behaviors::same())
      },
    )
  });
  let mut ctx = SignalCaptureContext::new("stashed-signals-restart");
  let behavior = Behaviors::supervise(inner).on_failure::<TestError>(backoff()).start(&mut ctx).expect("start");

  let next =
    behavior.interpret_message(&mut ctx, "fail").expect("backoff restart should stash and schedule").into_behavior();
  let behavior = next.canonicalize(&behavior, &mut ctx).expect("canonicalize after fail");
  assert_eq!(taken(&signals), ["gen1:pre_restart"]);
  let scheduled = ctx.scheduled_restart.take().expect("ScheduledRestart must be scheduled");

  let next = behavior.interpret_signal(&mut ctx, &Signal::PostStop).expect("stash PostStop");
  let behavior = next.canonicalize(&behavior, &mut ctx).expect("canonicalize after PostStop");
  let next = behavior.interpret_signal(&mut ctx, &Signal::PreRestart).expect("stash PreRestart");
  let behavior = next.canonicalize(&behavior, &mut ctx).expect("canonicalize after PreRestart");
  assert!(
    taken(&signals).is_empty(),
    "PostStop and PreRestart must be stashed during restartingInProgress instead of forwarded to target"
  );

  let restarted =
    behavior.interpret_supervisor_signal(&mut ctx, scheduled).expect("ScheduledRestart completes the restart");
  drop(restarted.canonicalize(&behavior, &mut ctx).expect("canonicalize after restart"));
  assert_eq!(
    taken(&signals),
    ["gen2:post_stop", "gen2:pre_restart"],
    "restarted behavior must receive deferred PostStop followed by PreRestart exactly once"
  );
}

// `Supervision.scala:236-237`: receiving own `ScheduledRestart` when no restart
// is in progress fails with `RestartSupervisorError`.
#[test]
fn unexpected_scheduled_restart_when_not_restarting_fails_with_a_typed_error() {
  let inner = Behaviors::try_receive_message(|message: &'static str| {
    if message == "fail" {
      return Err(ActorError::from(TestError::new("boom")));
    }
    Ok(Behaviors::same())
  });
  let mut ctx = SignalCaptureContext::new("unexpected-scheduled-restart");
  let behavior = Behaviors::supervise(inner).on_failure::<TestError>(backoff()).start(&mut ctx).expect("start");

  let next =
    behavior.interpret_message(&mut ctx, "fail").expect("backoff restart should stash and schedule").into_behavior();
  let behavior = next.canonicalize(&behavior, &mut ctx).expect("canonicalize after fail");
  let scheduled = ctx.scheduled_restart.take().expect("ScheduledRestart must be scheduled");

  let restarted =
    behavior.interpret_supervisor_signal(&mut ctx, scheduled).expect("first ScheduledRestart completes the restart");
  let behavior = restarted.canonicalize(&behavior, &mut ctx).expect("canonicalize after restart");

  let error = behavior
    .interpret_supervisor_signal(&mut ctx, scheduled)
    .expect_err("second ScheduledRestart while not restarting must fail");
  assert!(error.is::<RestartSupervisorError>(), "expected RestartSupervisorError, got {error:?}");
  assert!(
    error.to_string().contains("Unexpected ScheduledRestart when restart not in progress"),
    "unexpected error message: {error}"
  );
}

/// Has the scheduler send the first signal of the inner supervisor a second time.
struct RepeatFirstSignal(AtomicBool);

impl BehaviorInterceptor<&'static str> for RepeatFirstSignal {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<&'static str>,
    message: &'static str,
    target: &ReceiveTarget<'_, &'static str>,
  ) -> Result<PartialReceive<&'static str>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<&'static str>,
    signal: SupervisorSignal,
    target: &Behavior<&'static str>,
    _rewrap: Option<RewrapBehaviorFn<'_, &'static str>>,
  ) -> Result<Behavior<&'static str>, ActorError> {
    if !self.0.swap(true, Ordering::Relaxed) {
      drop(ctx.schedule_supervisor_signal(BACKOFF, signal));
    }
    target.interpret_supervisor_signal(ctx, signal)
  }
}

// `Supervision.scala:237-238`, `ActorAdapter.scala:236-267`: the supervisor of a running actor fails,
// and the parent sees why.
#[test]
fn the_parent_sees_the_typed_error_of_an_unexpected_scheduled_restart() {
  let kit = ActorTestKit::with_setup("unexpected-restart-of-child", ManualTime::config());
  let time = ManualTime::from_system(kit.system());
  let log = Log::default();
  let causes = kit.create_test_probe::<Option<RestartSupervisorError>>();
  let cause_to = causes.actor_ref().clone();
  let child_log = Arc::clone(&log);
  kit.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
    let supervised = logging(&child_log, SupervisorStrategy::restart_with_backoff(BACKOFF, BACKOFF, 0.0), None);
    let child = ctx.spawn_anonymous(Behaviors::intercept(|| RepeatFirstSignal(AtomicBool::new(false)), supervised));
    ctx.watch(&child);
    child.tell("fail");
    let cause_to = cause_to.clone();
    Behaviors::receive_signal(move |_ctx, signal| {
      if let Signal::ChildFailed(failed) = signal {
        cause_to.tell(failed.cause().with_ref(RestartSupervisorError::clone).expect("no other reader of the cause"));
      }
      Behaviors::same()
    })
  }));
  time.time_passes(Duration::ZERO);
  assert_eq!(taken(&log), ["started", "fail"]);
  time.time_passes(BACKOFF);
  time.time_passes(Duration::ZERO);
  assert_eq!(taken(&log), ["started"], "the first signal ends the backoff");
  causes.expect_no_message();

  time.time_passes(BACKOFF);
  time.time_passes(Duration::ZERO);

  assert_eq!(causes.receive_message(), Some(RestartSupervisorError::UnexpectedScheduledRestart));
}
