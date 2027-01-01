// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Tests for [`SchedulerSetup`](super::SchedulerSetup): the scheduler a system
//! runs on, as `ActorSystem::scheduler`, a weak handle and an actor context
//! see it.

use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use fraktor_actor_port::scheduler::SchedulerCloseError;
#[cfg(feature = "test-support")]
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;

use super::SchedulerSetup;
use crate::kernel::actor::actor_system::configuration::{LoggingSettings, SchedulerSettings};
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::logging::{
  filter::{DefaultLoggingFilter, LoggingFilter, LoggingFilterSetup},
  Info, LogEvent, LogLevel,
};
use crate::kernel::actor::scheduler::{
  AlreadyCancelled, Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::dispatch::{Dispatchers, DEFAULT_DISPATCHER_ID};
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

struct TaggedScheduler {
  tag: usize,
}

impl Scheduler for TaggedScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown("tagged scheduler runs nothing".into()))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown("tagged scheduler runs nothing".into()))
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

fn tag_of(scheduler: &Arc<dyn Scheduler>) -> Option<usize> {
  (scheduler.as_ref() as &dyn Any).downcast_ref::<TaggedScheduler>().map(|scheduler| scheduler.tag)
}

fn tagged_setup(created: &Arc<AtomicUsize>) -> ActorSystemSetup {
  let created = Arc::clone(created);
  ActorSystemSetup::empty().with_setup(SchedulerSetup::new(move |_, _, _| {
    let tag = created.fetch_add(1, Ordering::SeqCst) + 1;
    Arc::new(TaggedScheduler { tag }) as Arc<dyn Scheduler>
  }))
}

struct SchedulerProbe {
  seen: Arc<Mutex<Option<usize>>>,
}

impl Actor for SchedulerProbe {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    *self.seen.lock().unwrap() = tag_of(&context.scheduler());
    Ok(())
  }
}

#[test]
fn every_system_started_from_one_scheduler_setup_runs_on_its_own_scheduler() {
  let created = Arc::new(AtomicUsize::new(0));
  let setup = tagged_setup(&created);
  for tag in 1..=3 {
    let name = format!("SchedulerSetupSpec{tag}");
    let mut system = ActorSystem::with_setup(&name, Arc::new(ChannelBoundary::new()), setup.clone());
    assert_eq!(created.load(Ordering::SeqCst), tag, "the factory runs once per system");
    assert_eq!(tag_of(&system.scheduler()), Some(tag));
    assert_eq!(tag_of(&system.downgrade().scheduler()), Some(tag));

    let seen = Arc::new(Mutex::new(None));
    let observer = Arc::clone(&seen);
    let probe = system.actor_of(Props::new(move || SchedulerProbe { seen: Arc::clone(&observer) }));
    probe.tell("which scheduler", probe.clone());
    system.run_until_idle();
    assert_eq!(*seen.lock().unwrap(), Some(tag), "an actor context sees the injected scheduler");

    system.terminate_and_run();
  }
}

#[test]
fn a_system_without_a_scheduler_setup_runs_on_its_revolver_scheduler() {
  let mut system = ActorSystem::new("SchedulerSetupDefault", Arc::new(ChannelBoundary::new()));
  for scheduler in [system.scheduler(), system.downgrade().scheduler()] {
    assert!((scheduler.as_ref() as &dyn Any).is::<LightArrayRevolverScheduler>());
  }

  system.terminate_and_run();
}

#[test]
fn scheduler_factory_receives_settings_system_log_and_scheduler_thread_factory() {
  let mut observer = ActorSystem::new("SchedulerFactoryObserver", Arc::new(ChannelBoundary::new()));
  let logged = Arc::new(Mutex::new(Vec::<(String, Option<String>)>::new()));
  let sink = Arc::clone(&logged);
  let listener = observer.function_ref("info-listener", move |_sender, message| {
    if let Some(info) = message.downcast_ref::<Info>() {
      sink
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .push((String::from(info.log_source()), info.message().map(String::from)));
    }
  });
  let seen = Arc::new(Mutex::new(None::<(String, String)>));
  let captured = Arc::clone(&seen);
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Info))
    .with_setup(LoggingFilterSetup::new(move |stream| {
      stream.subscribe(Some(listener.clone()), EventClass::of::<Info>());
      Arc::new(DefaultLoggingFilter::new(stream)) as Arc<dyn LoggingFilter>
    }))
    .with_setup(SchedulerSetup::new(move |settings, log, threads| {
      let factory_name = (threads.as_ref() as &dyn Any)
        .downcast_ref::<MonitorableThreadFactory>()
        .expect("the scheduler receives a MonitorableThreadFactory")
        .name()
        .to_string();
      *captured.lock().unwrap() = Some((settings.name().to_string(), factory_name));
      log.log::<&str>(LogLevel::Info, "scheduler built", &[]);
      Arc::new(TaggedScheduler { tag: 99 }) as Arc<dyn Scheduler>
    }));

  let mut system = ActorSystem::with_setup("tim", Arc::new(ChannelBoundary::new()), setup);
  let recorded_seen = seen.lock().unwrap().clone();
  assert_eq!(recorded_seen, Some((String::from("tim"), String::from("tim-scheduler"))));
  let recorded_logs = logged.lock().unwrap().clone();
  assert!(
    recorded_logs.iter().any(|(source, message)| {
      source == "org.apache.pekko.actor.ActorSystemImpl(tim)" && message.as_deref() == Some("scheduler built")
    }),
    "expected scheduler factory log on the system log: {recorded_logs:?}",
  );

  system.terminate_and_run();
  observer.terminate_and_run();
}

/// Proves #2865: when `ActorSystemSetup` supplies both a custom
/// `LightArrayRevolverScheduler` via `SchedulerSetup` and a distinct
/// `ClockSetup`, both scheduler tasks and executor timers (such as
/// `ReceiveTimeout`) read the supplied wheel's clock rather than observing
/// mismatched clocks (`ActorSystem.scala:1177-1185`,
/// `LightArrayRevolverScheduler.scala:99-103`).
#[test]
fn custom_revolver_scheduler_clock_takes_precedence_over_clock_setup_for_executor_timers() {
  use std::sync::atomic::AtomicU64;

  use crate::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
  use crate::kernel::actor::scheduler::FnSchedulerTask;

  struct ManualClock {
    nanos: AtomicU64,
  }

  impl ManualClock {
    fn new() -> Self {
      Self { nanos: AtomicU64::new(0) }
    }

    fn advance(&self, delta: Duration) {
      self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::SeqCst);
    }
  }

  impl Clock for ManualClock {
    fn monotonic(&self) -> Duration {
      Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
    }
  }

  struct TimeoutProbe {
    timeouts: Arc<AtomicUsize>,
  }

  impl Actor for TimeoutProbe {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(50)));
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<ReceiveTimeout>() {
        self.timeouts.fetch_add(1, Ordering::SeqCst);
        context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      }
      Ok(())
    }
  }

  let wheel_clock = Arc::new(ManualClock::new());
  let setup_clock = Arc::new(ManualClock::new());
  let wheel_clock_for_setup = Arc::clone(&wheel_clock);
  let setup = ActorSystemSetup::empty()
    .with_setup(ClockSetup::new(Arc::clone(&setup_clock) as Arc<dyn Clock>))
    .with_setup(SchedulerSetup::new(move |_, _, _| {
      let settings = SchedulerSettings::new(Duration::from_millis(10));
      Arc::new(LightArrayRevolverScheduler::new(settings, Arc::clone(&wheel_clock_for_setup) as Arc<dyn Clock>))
        as Arc<dyn Scheduler>
    }));

  let mut system = ActorSystem::with_setup("ReconciledClockSpec", Arc::new(ChannelBoundary::new()), setup);
  let timeouts = Arc::new(AtomicUsize::new(0));
  let timeouts_for_actor = Arc::clone(&timeouts);
  let _probe = system.actor_of(Props::new(move || TimeoutProbe { timeouts: Arc::clone(&timeouts_for_actor) }));

  let scheduled_fired = Arc::new(AtomicUsize::new(0));
  let scheduled_for_task = Arc::clone(&scheduled_fired);
  let _cancellable = system
    .scheduler()
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        scheduled_for_task.fetch_add(1, Ordering::SeqCst);
      })),
      system.default_task_executor(),
    )
    .expect("schedule_once succeeds");
  system.run_until_idle();

  // Advancing only the overridden `ClockSetup` clock must fire neither timer.
  setup_clock.advance(Duration::from_millis(500));
  system.run_until_idle();
  assert_eq!(scheduled_fired.load(Ordering::SeqCst), 0, "scheduler task must read wheel clock");
  assert_eq!(timeouts.load(Ordering::SeqCst), 0, "executor ReceiveTimeout must also read wheel clock");

  // Advancing the custom wheel's clock fires both consistently.
  wheel_clock.advance(Duration::from_millis(100));
  system.run_until_idle();
  assert_eq!(scheduled_fired.load(Ordering::SeqCst), 1, "scheduler task fired on wheel clock");
  assert_eq!(timeouts.load(Ordering::SeqCst), 1, "executor ReceiveTimeout fired on wheel clock");

  system.terminate_and_run();
}

/// A clock that the test moves.
#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl HandClock {
  fn advance(&self, step: Duration) {
    *self.0.lock().unwrap() += step;
  }
}

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

/// `LightArrayRevolverScheduler.scala:62-88` checks the tick when a wheel is
/// made. `ActorSystem.scala:1177-1185` makes only the scheduler that the settings
/// name, so with another one nobody checks it.
#[test]
fn a_system_with_a_supplied_scheduler_checks_no_tick_of_a_wheel() {
  let setup = tagged_setup(&Arc::default()).with_setup(SchedulerSettings::new(Duration::from_nanos(1)));

  let mut system = ActorSystem::with_setup("NoWheelTick", Arc::new(ChannelBoundary::new()), setup);

  assert_eq!(tag_of(&system.scheduler()), Some(1));
  system.terminate_and_run();
}

/// `LightArrayRevolverScheduler.scala:248-253`: the longest delay is a limit of
/// the wheel. Another scheduler judges the delay of the shutdown action itself
/// when a dispatcher schedules it (`AbstractDispatcher.scala:245-262`).
#[test]
fn only_the_wheel_limits_the_shutdown_timeout_of_a_dispatcher() {
  let dispatchers =
    Dispatchers::with_defaults().with_shutdown_timeout(DEFAULT_DISPATCHER_ID, Duration::from_secs(100_000_000));
  let start = |setup: ActorSystemSetup| {
    let setup = setup.with_setup(dispatchers.clone());
    ActorSystem::try_with_setup("ShutdownTimeoutLimit", Arc::new(ChannelBoundary::new()), setup)
  };

  assert!(start(ActorSystemSetup::empty()).is_err(), "the wheel cannot count so many ticks");
  let mut system = start(tagged_setup(&Arc::default())).expect("the supplied scheduler has no such limit");
  system.terminate_and_run();
}

/// `ActorSystem.scala:996, 1177-1185`: the system has no wheel that a drive could
/// step, however far its clock has moved.
#[cfg(feature = "test-support")]
#[test]
fn a_system_with_a_supplied_scheduler_has_no_wheel_to_step() {
  let clock = Arc::new(HandClock::default());
  let tick = Duration::from_millis(25);
  let setup = tagged_setup(&Arc::default())
    .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
    .with_setup(SchedulerSettings::new(tick));
  let mut system = ActorSystem::with_setup("NoWheelStep", Arc::new(ChannelBoundary::new()), setup);
  assert_eq!(system.downgrade().scheduler_tick_duration(), tick, "the settings still name the tick");
  assert_eq!(system.advance_scheduler_tick(), TickOutcome::Sleep(tick));

  clock.advance(Duration::from_secs(1));

  assert_eq!(system.advance_scheduler_tick(), TickOutcome::Sleep(tick));
  system.terminate_and_run();
  assert_eq!(system.advance_scheduler_tick(), TickOutcome::Stopped);
}

/// The clock of the system does not come from a wheel: it is the one of the
/// `ClockSetup`, else the one of the boundary.
#[test]
fn a_system_with_a_supplied_scheduler_keeps_its_clock() {
  let clock = Arc::new(HandClock::default());
  clock.advance(Duration::from_secs(7));
  let with_clock = tagged_setup(&Arc::default()).with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  let mut system = ActorSystem::with_setup("SuppliedClock", Arc::new(ChannelBoundary::new()), with_clock);
  for clock in [system.monotonic_clock(), system.downgrade().monotonic_clock()] {
    assert_eq!(clock.expect("the setup has a clock").monotonic(), Duration::from_secs(7));
  }
  system.terminate_and_run();

  let without_clock = tagged_setup(&Arc::default());
  let mut system = ActorSystem::with_setup("BoundaryClock", Arc::new(ChannelBoundary::new()), without_clock);
  for clock in [system.monotonic_clock(), system.downgrade().monotonic_clock()] {
    assert!(clock.is_some(), "the boundary has a clock");
  }
  system.terminate_and_run();
}

/// Notes at each `close` whether the system then counts its scheduler as closed.
#[derive(Default)]
struct ClosingScheduler {
  system: Mutex<Option<WeakActorSystem>>,
  closes: Mutex<Vec<bool>>,
}

impl Scheduler for ClosingScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled))
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    let system = self.system.lock().unwrap().take().expect("the system is noted before it ends");
    self.closes.lock().unwrap().push(system.scheduler_is_closed());
    panic!("the scheduler fails to close");
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

/// `ActorSystem.scala:1193-1196`: the end of the system closes its scheduler. The
/// system then counts it as closed, also when `close` fails.
#[test]
fn the_end_of_a_system_closes_a_supplied_scheduler_once() {
  let closing = Arc::new(ClosingScheduler::default());
  let supplied = Arc::clone(&closing);
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&supplied) as Arc<dyn Scheduler>));
  let mut system = ActorSystem::with_setup("ClosesSupplied", Arc::new(ChannelBoundary::new()), setup);
  let weak = system.downgrade();
  *closing.system.lock().unwrap() = Some(weak.clone());
  assert!(!weak.scheduler_is_closed());

  let ended = catch_unwind(AssertUnwindSafe(|| system.terminate_and_run()));

  assert_eq!(*closing.closes.lock().unwrap(), [false], "closed once, and open until `close` has ended");
  assert!(weak.scheduler_is_closed(), "the end of the system: {ended:?}");
}
