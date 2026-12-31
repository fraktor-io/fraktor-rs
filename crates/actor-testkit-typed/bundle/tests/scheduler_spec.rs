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

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/SchedulerSpec.scala`.

use std::{
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, ManualTime};

/// Port of `SchedulerSpec.compileOnly` (`SchedulerSpec.scala:20-28`):
/// verifies scheduling closures with `schedule_with_fixed_delay`,
/// `schedule_at_fixed_rate`, and `schedule_once` on the typed `Scheduler`.
#[test]
fn typed_scheduler_accepts_fixed_delay_fixed_rate_and_once_closures() {
  let mut kit = ActorTestKit::with_setup("SchedulerSpec", ManualTime::config());
  let manual_time = ManualTime::from_system(kit.system());
  let scheduler = kit.system().scheduler();
  let executor = kit.system().execution_context();

  let fixed_delay_runs = Arc::new(AtomicUsize::new(0));
  let fixed_rate_runs = Arc::new(AtomicUsize::new(0));
  let once_runs = Arc::new(AtomicUsize::new(0));

  let fixed_delay_counter = Arc::clone(&fixed_delay_runs);
  let fixed_delay = scheduler
    .schedule_with_fixed_delay(
      Duration::from_millis(10),
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        fixed_delay_counter.fetch_add(1, Ordering::Relaxed);
      })),
      Arc::clone(&executor),
    )
    .expect("schedule_with_fixed_delay must succeed");

  let fixed_rate_counter = Arc::clone(&fixed_rate_runs);
  let fixed_rate = scheduler
    .schedule_at_fixed_rate(
      Duration::from_millis(10),
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        fixed_rate_counter.fetch_add(1, Ordering::Relaxed);
      })),
      Arc::clone(&executor),
    )
    .expect("schedule_at_fixed_rate must succeed");

  let once_counter = Arc::clone(&once_runs);
  let _once = scheduler
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        once_counter.fetch_add(1, Ordering::Relaxed);
      })),
      executor,
    )
    .expect("schedule_once must succeed");

  manual_time.time_passes(Duration::from_millis(20));

  assert_eq!(fixed_delay_runs.load(Ordering::Relaxed), 2);
  assert_eq!(fixed_rate_runs.load(Ordering::Relaxed), 2);
  assert_eq!(once_runs.load(Ordering::Relaxed), 1);

  assert!(fixed_delay.cancel());
  assert!(fixed_rate.cancel());
  kit.shutdown_test_kit();
}

/// Regression test for #2633: typed `ActorContext::schedule_once` must send on
/// the actor's own dispatcher (`ActorContextAdapter.scala:139-140`), so a
/// blocked default dispatcher does not delay it.
#[test]
fn typed_schedule_once_delivers_on_actor_dispatcher_when_default_is_blocked() {
  use std::sync::{mpsc, Mutex};
  use std::thread;

  use fraktor_actor::adaptor::std_dispatcher_prerequisites;
  use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
  use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
  use fraktor_actor_port::{
    DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
  };
  use fraktor_actor_typed_kernel::behavior::Behaviors;
  use fraktor_actor_typed_kernel::props::Props;
  use fraktor_testkit::test_kit_extension::TestTimeFactor;

  struct SingleThreadExecutor {
    tx: Mutex<Option<mpsc::Sender<Runnable>>>,
  }

  impl DispatcherExecutor for SingleThreadExecutor {
    fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
      let guard = self.tx.lock().unwrap();
      match &*guard {
        | Some(tx) => tx.send(task).map_err(|err| RejectedExecution::new(err.0).into()),
        | None => Err(RejectedExecution::new(task).into()),
      }
    }

    fn shutdown(&self) {
      self.tx.lock().unwrap().take();
    }
  }

  struct SingleThreadFactory;

  impl DispatcherExecutorFactory for SingleThreadFactory {
    fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
      let (tx, rx) = mpsc::channel::<Runnable>();
      thread::spawn(move || {
        while let Ok(task) = rx.recv() {
          task.run();
        }
      });
      Box::new(SingleThreadExecutor { tx: Mutex::new(Some(tx)) })
    }

    fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      self.create(name)
    }
  }

  const WORKER: &str = "typed-worker-dispatcher";
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(SingleThreadFactory), Throughput::new(5))
    .with_executor(WORKER, Arc::new(SingleThreadFactory), Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut kit = ActorTestKit::with_setup("TypedScheduleOnceBlockedDefault", setup);

  let (fired_tx, fired_rx) = mpsc::channel();
  let behavior = Behaviors::receive(move |ctx, msg: &'static str| {
    if msg == "go" {
      let self_ref = ctx.self_ref().clone();
      drop(ctx.schedule_once(Duration::from_millis(20), &self_ref, "tick"));
    } else if msg == "tick" {
      match fired_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
    }
    Behaviors::same()
  });
  let actor = kit.spawn_with_props(behavior, Props::empty().with_dispatcher_from_config(WORKER));

  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  kit
    .system()
    .execution_context()
    .execute(Box::new(move || {
      match entered_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
      match release_rx.recv() {
        | Ok(()) | Err(_) => {},
      }
    }))
    .expect("the executor takes the task");
  entered_rx.recv_timeout(limit).expect("default dispatcher thread must be occupied");

  actor.tell("go");

  let outcome = fired_rx.recv_timeout(limit);
  release_tx.send(()).expect("the task holds the thread until this");
  kit.shutdown_test_kit();
  assert!(outcome.is_ok(), "typed schedule_once must deliver on actor dispatcher when default is blocked");
}
