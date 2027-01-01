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

//! The scheduler of the system while the callbacks registered with
//! `register_on_termination` run (#2554).
//!
//! Pekko v2.0.0 registers `stopScheduler()` as the first termination callback
//! (`ActorSystem.scala:1093`) and runs the callbacks in reverse order of
//! insertion (`ActorSystem.scala:1335-1363`), so every callback of the user
//! still finds the scheduler open, and `whenTerminated` completes after it
//! has closed.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

/// A system whose default dispatcher is a pool of four threads, which end it
/// without a caller that drives it.
fn threaded(name: &str) -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// A system that ends as its caller drives it.
fn by_hand(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

/// Starts the end, drives it when the system has no threads of its own, and
/// waits until `whenTerminated` has completed.
fn end(system: &mut ActorSystem) {
  drop(system.terminate());
  let deadline = Instant::now() + dilated(10_000);
  while !system.when_terminated().is_completed() {
    assert!(Instant::now() < deadline, "the system ends");
    system.run_until_idle();
    thread::yield_now();
  }
}

fn once(run: impl Fn() + Send + Sync + 'static) -> Arc<dyn SchedulerTask> {
  Arc::new(FnSchedulerTask::new(run))
}

fn on_close(run: impl Fn() + Send + Sync + 'static) -> Arc<dyn SchedulerTask> {
  Arc::new(FnSchedulerTask::run_on_close(run))
}

fn assert_shut_down(scheduler: &Arc<dyn Scheduler>) {
  let refused = scheduler.schedule_once(dilated(10), once(|| {}), Arc::new(InlineTaskExecutor::new())).err();
  assert_eq!(refused, Some(ScheduleError::SchedulerShutDown("cannot enqueue after timer shutdown".into())));
}

#[test]
fn control_the_scheduler_accepts_and_fires_before_the_end() {
  let system = threaded("control");
  let (fired, seen) = mpsc::channel();
  let context = system.execution_context();
  let task = once(move || fired.send(()).unwrap_or(()));
  system.scheduler().schedule_once(dilated(50), task, context).expect("an open scheduler accepts the task");
  seen.recv_timeout(dilated(5_000)).expect("the timer fires");
}

fn a_callback_can_schedule(mut system: ActorSystem) {
  let scheduler = system.scheduler();
  let context = system.execution_context();
  let (tell, answer) = mpsc::channel();
  let in_callback = Arc::clone(&scheduler);
  system
    .register_on_termination(move || {
      let booked = in_callback.schedule_once(dilated(10), once(|| {}), context);
      tell.send(booked.map(|_| ())).unwrap_or(());
    })
    .unwrap();
  end(&mut system);
  assert_eq!(answer.recv_timeout(dilated(5_000)).expect("the callback runs"), Ok(()));
  assert_shut_down(&scheduler);
}

#[test]
fn a_termination_callback_can_schedule_on_a_threaded_system() {
  a_callback_can_schedule(threaded("schedulesThreaded"));
}

#[test]
fn a_termination_callback_can_schedule_on_a_system_driven_by_hand() {
  a_callback_can_schedule(by_hand("schedulesByHand"));
}

fn a_timer_fires_while_a_callback_waits(mut system: ActorSystem) {
  let (fired, seen) = mpsc::channel();
  let (tell, answer) = mpsc::channel();
  system.register_on_termination(move || tell.send(seen.recv_timeout(dilated(5_000))).unwrap_or(())).unwrap();
  let task = once(move || fired.send(()).unwrap_or(()));
  let context = system.execution_context();
  system.scheduler().schedule_once(dilated(300), task, context).expect("an open scheduler accepts the task");
  end(&mut system);
  assert_eq!(answer.recv_timeout(dilated(10_000)).expect("the callback runs"), Ok(()));
}

#[test]
fn a_timer_booked_before_the_end_fires_while_a_termination_callback_of_a_threaded_system_runs() {
  a_timer_fires_while_a_callback_waits(threaded("firesThreaded"));
}

// A `std` build has a thread that drives the scheduler also when nothing but
// its caller drives the system.
#[test]
fn a_timer_booked_before_the_end_fires_while_a_termination_callback_of_a_system_driven_by_hand_runs() {
  a_timer_fires_while_a_callback_waits(by_hand("firesByHand"));
}

/// Closing runs what a callback booked to run on close and drops the rest
/// (`LightArrayRevolverScheduler.scala:188-210`), before `whenTerminated`
/// completes.
fn what_a_callback_booked_ends_with_the_scheduler(mut system: ActorSystem) {
  let scheduler = system.scheduler();
  let context = system.execution_context();
  let ended = system.when_terminated();
  let log = Arc::new(Mutex::new(Vec::new()));
  for name in ["first", "last"] {
    let (log, ended) = (Arc::clone(&log), ended.clone());
    let (scheduler, context) = (Arc::clone(&scheduler), Arc::clone(&context));
    system
      .register_on_termination(move || {
        log.lock().unwrap().push(name);
        let (plain, closing) = (Arc::clone(&log), Arc::clone(&log));
        scheduler
          .schedule_once(Duration::from_secs(600), once(move || plain.lock().unwrap().push("plain")), context.clone())
          .expect("a callback books a task");
        let task = on_close(move || {
          assert!(!ended.is_completed(), "the scheduler closes before the end completes");
          closing.lock().unwrap().push("on close");
        });
        scheduler.schedule_once(Duration::from_secs(600), task, context).expect("a callback books a closing task");
        assert!(name != "last", "the first callback to run fails");
      })
      .unwrap();
  }
  end(&mut system);
  assert_eq!(*log.lock().unwrap(), ["last", "first", "on close", "on close"]);
  assert_shut_down(&scheduler);
}

#[test]
fn the_scheduler_of_a_threaded_system_closes_after_the_last_callback_also_when_one_panics() {
  what_a_callback_booked_ends_with_the_scheduler(threaded("closesThreaded"));
}

#[test]
fn the_scheduler_of_a_system_driven_by_hand_closes_after_the_last_callback_also_when_one_panics() {
  what_a_callback_booked_ends_with_the_scheduler(by_hand("closesByHand"));
}

/// A scheduler of the user that counts its closes and panics in each.
#[derive(Default)]
struct Failing(AtomicUsize);

impl Scheduler for Failing {
  fn schedule_once(
    &self,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::SchedulerShutDown("runs nothing".into()))
  }

  fn schedule_with_fixed_delay(
    &self,
    _: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(interval, task, executor)
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("the scheduler fails to close");
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

// `stopScheduler()` is a termination callback, and one that throws keeps
// neither the end from completing nor its caller from returning
// (`ActorSystem.scala:1354`).
#[test]
fn a_scheduler_of_the_user_closes_once_after_the_callbacks_and_its_failure_does_not_keep_the_end() {
  let scheduler = Arc::new(Failing::default());
  let made = Arc::clone(&scheduler);
  let setup = SchedulerSetup::new(move |_, _, _| Arc::clone(&made) as Arc<dyn Scheduler>);
  let setup = ActorSystemSetup::empty()
    .with_setup(setup)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = ActorSystem::with_setup("customScheduler", Arc::new(ChannelBoundary::new()), setup);
  let (closes, seen) = (Arc::clone(&scheduler), Arc::new(AtomicUsize::new(usize::MAX)));
  let in_callback = Arc::clone(&seen);
  system.register_on_termination(move || in_callback.store(closes.0.load(Ordering::SeqCst), Ordering::SeqCst)).unwrap();
  end(&mut system);
  assert_eq!(seen.load(Ordering::SeqCst), 0, "the scheduler is open while the callback runs");
  assert_eq!(scheduler.0.load(Ordering::SeqCst), 1, "the scheduler closes once");
}
