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
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use super::SchedulerSetup;
use crate::kernel::actor::actor_system::configuration::LoggingSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{
  filter::{DefaultLoggingFilter, LoggingFilter, LoggingFilterSetup},
  Info, LogEvent, LogLevel,
};
use crate::kernel::actor::scheduler::{
  Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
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
    Err(ScheduleError::SchedulerShutDown("tagged scheduler runs nothing".into()))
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
