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

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::mem;
use core::time::Duration;
use std::env;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::thread;

use portable_atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use spin::Mutex;

use super::LazyDispatcherExecutor;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::scheduler::{
  AlreadyCancelled, Cancellable, LightArrayRevolverScheduler, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
  WeakScheduler,
};
use crate::kernel::dispatch::{
  calling_thread::ManualExecutor,
  mailbox::{Mailbox, MailboxCell, Next},
  message_queue::UnboundedQueue,
  pool::{DispatcherPool, LazyDispatcherPrerequisites, PoolAttachment},
  RunLimits, SystemMessage, Throughput, DEFAULT_SHUTDOWN_TIMEOUT,
};
use crate::kernel::message::Envelope;
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
use crate::kernel::tests::{finishes_within, on_a_host_that_answers_usize_max, NoSystem};
use fraktor_actor_domain::dispatch::{DispatcherLifecycle, ShutdownSchedule};
use fraktor_actor_port::{
  thread::NoThread, Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};

// Replays specs/dispatcher_lifecycle.qnt traces on the dispatcher (#1513).
mod lazy_dispatcher_executor_mbt_test;
// Replays specs/dispatcher_creation.qnt traces on the dispatcher (#1513).
mod dispatcher_creation_mbt_test;
// Replays the creation on a host that answers `Some(usize::MAX)` (#2456).
mod dispatcher_creation_sentinel_mbt_test;

impl LazyDispatcherExecutor {
  /// Returns the number of inhabitants.
  pub(crate) fn inhabitants(&self) -> u64 {
    self.state.with(|state| state.lifecycle.inhabitants())
  }

  /// Returns the executor if one exists, without making one.
  pub(crate) fn current_executor(&self) -> Option<Arc<dyn DispatcherExecutor>> {
    self.state.with(|state| state.executor.as_ref().map(Arc::clone))
  }

  /// Returns the lifecycle as the domain sees it.
  pub(crate) fn lifecycle(&self) -> DispatcherLifecycle {
    self.state.with(|state| state.lifecycle)
  }

  /// Returns the number of callers waiting for the executor being made, or
  /// `None` when no creation is reserved.
  pub(crate) fn creation_waiters(&self) -> Option<usize> {
    self.state.with(|state| state.creation.as_ref().map(|pending| pending.waiters.len()))
  }
}

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, as CI slows the runner's
/// clock down.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

const TICK: Duration = Duration::from_millis(10);

type Task = Runnable;

/// A clock the test moves by hand.
struct HandClock {
  nanos: AtomicU64,
}

impl HandClock {
  fn advance(&self, by: Duration) {
    self.nanos.fetch_add(u64::try_from(by.as_nanos()).expect("a short time"), Ordering::SeqCst);
  }
}

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
  }
}

/// An executor that keeps the tasks handed to it until the test runs them,
/// and drops the ones left when it shuts down.
struct Held {
  tasks: Mutex<Vec<Task>>,
  shut: AtomicBool,
  shutdowns: Arc<AtomicUsize>,
  full: Arc<AtomicBool>,
  without_thread: Arc<AtomicBool>,
}

impl Held {
  fn run_all(&self) {
    let tasks = mem::take(&mut *self.tasks.lock());
    tasks.into_iter().for_each(Runnable::run);
  }
}

impl DispatcherExecutor for Held {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    if self.shut.load(Ordering::Acquire) {
      return Err(RejectedExecution::new(task).into());
    }
    self.tasks.lock().push(task);
    if self.without_thread.load(Ordering::Acquire) {
      return Err(NoThread::new("no thread is left".into()).into());
    }
    Ok(())
  }

  fn shutdown(&self) {
    self.shut.store(true, Ordering::Release);
    self.shutdowns.fetch_add(1, Ordering::AcqRel);
    let dropped = mem::take(&mut *self.tasks.lock());
    drop(dropped);
  }
}

/// Makes [`Held`] executors and keeps a handle to each.
#[derive(Default)]
struct HeldFactory {
  made: Mutex<Vec<Arc<Held>>>,
  shutdowns: Arc<AtomicUsize>,
  /// What every executor answers to whether it is at full throttle.
  full: Arc<AtomicBool>,
  /// Whether every executor keeps its tasks without a thread to run them.
  without_thread: Arc<AtomicBool>,
  on_create: Mutex<Option<Box<dyn FnOnce() + Send>>>,
  /// Runs in every call, after `on_create`.
  gate: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl HeldFactory {
  fn made(&self) -> usize {
    self.made.lock().len()
  }

  fn latest(&self) -> Arc<Held> {
    Arc::clone(self.made.lock().last().expect("an executor was made"))
  }

  fn shutdowns(&self) -> usize {
    self.shutdowns.load(Ordering::Acquire)
  }
}

/// The executor the factory hands out: a handle to a [`Held`] the factory keeps.
struct HeldHandle(Arc<Held>);

impl DispatcherExecutor for HeldHandle {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.0.execute(task)
  }

  fn is_at_full_throttle(&self) -> bool {
    self.0.full.load(Ordering::Acquire)
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

impl DispatcherExecutorFactory for HeldFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    let held = Arc::new(Held {
      tasks: Mutex::new(Vec::new()),
      shut: AtomicBool::new(false),
      shutdowns: Arc::clone(&self.shutdowns),
      full: Arc::clone(&self.full),
      without_thread: Arc::clone(&self.without_thread),
    });
    self.made.lock().push(Arc::clone(&held));
    let on_create = self.on_create.lock().take();
    if let Some(on_create) = on_create {
      on_create();
    }
    let gate = self.gate.lock().clone();
    if let Some(gate) = gate {
      gate();
    }
    Box::new(HeldHandle(held))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// A dispatcher of `HeldFactory` executors, its scheduler and the clock that drives it.
struct Rig {
  factory: Arc<HeldFactory>,
  clock: Arc<HandClock>,
  scheduler: Option<Arc<LightArrayRevolverScheduler>>,
  dispatcher: Arc<LazyDispatcherExecutor>,
}

impl Rig {
  fn new() -> Self {
    let factory = Arc::new(HeldFactory::default());
    let clock = Arc::new(HandClock { nanos: AtomicU64::new(0) });
    let scheduler =
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::clone(&clock) as Arc<dyn Clock>));
    let dispatcher = LazyDispatcherExecutor::new(
      String::from("sys-dispatcher"),
      Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
      DEFAULT_SHUTDOWN_TIMEOUT,
      LazyDispatcherPrerequisites {
        scheduler: WeakScheduler::wheel(Arc::downgrade(&scheduler)),
        locks: &SpinLockFactory,
      },
    );
    Self { factory, clock, scheduler: Some(scheduler), dispatcher }
  }

  /// Lets `shutdown-timeout` pass and runs what the scheduler has due.
  /// The wheel takes in what was scheduled at the next tick, so it ticks
  /// once before the clock moves, as a driver ticking all along would.
  fn pass_timeout(&self) {
    if let Some(scheduler) = &self.scheduler {
      scheduler.fire_due_tasks(&|| {});
      self.clock.advance(DEFAULT_SHUTDOWN_TIMEOUT + TICK * 2);
      scheduler.fire_due_tasks(&|| {});
    }
  }

  fn close_scheduler(&self) {
    if let Some(scheduler) = &self.scheduler {
      assert_eq!(scheduler.close(), Ok(()));
    }
  }
}

#[test]
fn an_idle_dispatcher_shuts_its_executor_down_after_the_timeout() {
  let rig = Rig::new();
  let attachment = PoolAttachment::shared(&rig.dispatcher);
  assert!(rig.dispatcher.executor().is_some());
  assert_eq!(rig.factory.made(), 1);
  drop(attachment);
  assert!(rig.dispatcher.lifecycle().schedule() == ShutdownSchedule::Scheduled);
  assert_eq!(rig.factory.shutdowns(), 0, "nothing shuts down before the timeout");
  rig.pass_timeout();
  assert_eq!(rig.factory.shutdowns(), 1);
  assert!(rig.dispatcher.current_executor().is_none());
}

#[test]
fn an_actor_attaching_before_the_timeout_keeps_the_executor() {
  let rig = Rig::new();
  let first = PoolAttachment::shared(&rig.dispatcher);
  rig.dispatcher.executor().expect("an executor");
  drop(first);
  let second = PoolAttachment::shared(&rig.dispatcher);
  rig.pass_timeout();
  assert_eq!(rig.factory.shutdowns(), 0);
  assert!(rig.dispatcher.current_executor().is_some());
  assert_eq!(rig.factory.made(), 1, "the same executor serves the next actor");
  drop(second);
}

// `teamWork` reads the lazy `executor`, so asking makes it
// (`BalancingDispatcher.scala:116`, `Dispatcher.scala:53`). A thread pool that
// has no thread yet is full (`AbstractDispatcher.scala:535`).
#[test]
fn asking_for_the_throttle_makes_the_executor_and_relays_its_answer() {
  let rig = Rig::new();
  rig.factory.full.store(true, Ordering::Release);
  assert!(!rig.dispatcher.is_at_full_throttle(), "no inhabitant, no executor to ask");
  assert_eq!(rig.factory.made(), 0);

  rig.dispatcher.attach();
  assert!(rig.dispatcher.is_at_full_throttle(), "the new executor says that it is full");
  assert_eq!(rig.factory.made(), 1);
  rig.factory.full.store(false, Ordering::Release);
  assert!(!rig.dispatcher.is_at_full_throttle());
  assert_eq!(rig.factory.made(), 1, "the same executor is asked again");
  rig.dispatcher.detach();
}

#[test]
fn work_after_a_shutdown_makes_a_new_executor() {
  let rig = Rig::new();
  let first = PoolAttachment::shared(&rig.dispatcher);
  rig.dispatcher.executor().expect("an executor");
  drop(first);
  rig.pass_timeout();
  assert!(rig.dispatcher.executor().is_none(), "no inhabitant, no executor");
  let ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&ran);
  rig.dispatcher.execute(Runnable::new(move || flag.store(true, Ordering::Release))).expect("the task is taken");
  assert_eq!(rig.factory.made(), 2, "LazyExecutorServiceDelegate makes the executor again");
  assert_eq!(rig.dispatcher.inhabitants(), 1, "the task is an inhabitant until it ends");
  rig.factory.latest().run_all();
  assert!(ran.load(Ordering::Acquire));
  assert_eq!(rig.dispatcher.inhabitants(), 0);
  assert!(rig.dispatcher.lifecycle().schedule() == ShutdownSchedule::Scheduled);
}

#[test]
fn concurrent_tasks_share_one_executor_per_generation() {
  finishes_within(dilated(Duration::from_secs(10)), "concurrent dispatcher submissions", || {
    let rig = Rig::new();
    for generation in 1..=2 {
      let (creating, started) = mpsc::channel();
      let (release, ready) = mpsc::channel();
      *rig.factory.on_create.lock() = Some(Box::new(move || {
        creating.send(()).unwrap();
        ready.recv().unwrap();
      }));
      let dispatcher = Arc::clone(&rig.dispatcher);
      let first = thread::spawn(move || dispatcher.execute(Runnable::new(|| {})).expect("the first task is taken"));
      started.recv().unwrap();
      let (submitting, submitted) = mpsc::channel();
      let (done, finished) = mpsc::channel();
      let dispatcher = Arc::clone(&rig.dispatcher);
      let second = thread::spawn(move || {
        submitting.send(()).unwrap();
        dispatcher.execute(Runnable::new(|| {})).expect("the concurrent task is taken");
        done.send(()).unwrap();
      });
      submitted.recv().unwrap();
      let early_completion = finished.recv_timeout(dilated(Duration::from_millis(150)));
      release.send(()).unwrap();
      first.join().unwrap();
      second.join().unwrap();

      assert_eq!(rig.factory.made(), generation, "both tasks share the executor of their generation");
      assert_eq!(early_completion, Err(mpsc::RecvTimeoutError::Timeout));
      rig.factory.latest().run_all();
      rig.pass_timeout();
      assert_eq!(rig.factory.shutdowns(), generation);
    }
  });
}

#[test]
fn a_factory_panic_leaves_creation_available_for_retry() {
  finishes_within(dilated(Duration::from_secs(10)), "retry after a factory panic", || {
    let rig = Rig::new();
    let attachment = PoolAttachment::shared(&rig.dispatcher);
    *rig.factory.on_create.lock() = Some(Box::new(|| panic!("factory failed")));
    let failed = catch_unwind(AssertUnwindSafe(|| rig.dispatcher.execute(Runnable::new(|| {}))));
    assert!(failed.is_err());
    assert_eq!(rig.dispatcher.inhabitants(), 1, "only the mailbox remains after the panic");

    let ran = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&ran);
    rig
      .dispatcher
      .execute(Runnable::new(move || flag.store(true, Ordering::Release)))
      .expect("a retry can start a pool");
    rig.factory.latest().run_all();
    assert!(ran.load(Ordering::Acquire));
    drop(attachment);
  });
}

#[test]
fn a_factory_reentering_its_dispatcher_does_not_wait_for_itself() {
  finishes_within(dilated(Duration::from_secs(10)), "factory reentry", || {
    let rig = Rig::new();
    let attachment = PoolAttachment::shared(&rig.dispatcher);
    let dispatcher = Arc::downgrade(&rig.dispatcher);
    *rig.factory.on_create.lock() = Some(Box::new(move || {
      assert!(dispatcher.upgrade().unwrap().executor().is_none(), "a reentrant call cannot use the pending executor");
    }));

    assert!(rig.dispatcher.executor().is_some());
    assert_eq!(rig.factory.made(), 1);
    drop(attachment);
  });
}

/// Two callers that the host names `usize::MAX` may be two contexts, so the
/// second one is not refused as a call back from the factory (#2456).
#[test]
fn a_caller_named_usize_max_is_not_taken_for_the_creator() {
  finishes_within(dilated(Duration::from_secs(10)), "creation beside a caller named usize::MAX", || {
    let rig = Rig::new();
    let attachment = PoolAttachment::shared(&rig.dispatcher);
    let dispatcher = Arc::downgrade(&rig.dispatcher);
    *rig.factory.on_create.lock() = Some(Box::new(move || {
      on_a_host_that_answers_usize_max(move || {
        assert!(dispatcher.upgrade().unwrap().executor().is_some(), "another context makes an executor of its own");
      });
    }));

    let creator = Arc::clone(&rig.dispatcher);
    on_a_host_that_answers_usize_max(move || assert!(creator.executor().is_some()));
    assert_eq!((rig.factory.made(), rig.factory.shutdowns()), (2, 1), "the first installed executor is kept");
    drop(attachment);
  });
}

#[test]
fn a_task_after_termination_shuts_its_executor_down_when_it_ends() {
  let rig = Rig::new();
  rig.close_scheduler();
  rig.dispatcher.terminate();
  rig.dispatcher.execute(Runnable::new(|| {})).expect("the task is taken");
  assert_eq!(rig.factory.made(), 1);
  rig.factory.latest().run_all();
  assert_eq!(rig.factory.shutdowns(), 1, "the closed scheduler refuses the timer, so the executor shuts at once");
  assert!(rig.dispatcher.current_executor().is_none());
}

#[test]
fn closing_the_scheduler_runs_the_waiting_shutdown() {
  let rig = Rig::new();
  let attachment = PoolAttachment::shared(&rig.dispatcher);
  rig.dispatcher.executor().expect("an executor");
  drop(attachment);
  rig.close_scheduler();
  assert_eq!(rig.factory.shutdowns(), 1);
  assert!(rig.dispatcher.lifecycle().schedule() == ShutdownSchedule::Unscheduled);
}

#[test]
fn a_twice_refused_task_leaves_no_inhabitant() {
  let rig = Rig::new();
  let attachment = PoolAttachment::shared(&rig.dispatcher);
  let executor = rig.dispatcher.executor().expect("an executor");
  executor.shutdown();
  let refused = rig.dispatcher.execute(Runnable::new(|| {}));
  assert!(refused.is_err(), "a shut down executor refuses twice");
  assert_eq!(rig.dispatcher.inhabitants(), 1, "refusal detaches before Err is returned");
  drop(refused);
  assert_eq!(rig.dispatcher.inhabitants(), 1, "dropping RejectedExecution does not detach again");
  drop(attachment);
}

// Leak check: a scheduled shutdown holds the dispatcher only weakly, so the
// dispatcher goes away with its last owner, and the timer that fires later
// finds nothing to do.
#[test]
fn a_scheduled_shutdown_does_not_keep_the_dispatcher_alive() {
  let rig = Rig::new();
  let attachment = PoolAttachment::shared(&rig.dispatcher);
  rig.dispatcher.executor().expect("an executor");
  drop(attachment);
  let weak: Weak<LazyDispatcherExecutor> = Arc::downgrade(&rig.dispatcher);
  let Rig { dispatcher, scheduler, clock, .. } = rig;
  drop(dispatcher);
  assert!(weak.upgrade().is_none(), "the timer keeps no strong reference");
  let scheduler = scheduler.expect("the scheduler");
  scheduler.fire_due_tasks(&|| {});
  clock.advance(DEFAULT_SHUTDOWN_TIMEOUT + TICK * 2);
  scheduler.fire_due_tasks(&|| {});
}

// Pekko alignment (#2630, AbstractDispatcher.scala:55-64, 208-218):
// When a custom executor drops accepted tasks without calling `run()`,
// the dispatcher does not decrement its inhabitant count via a drop hook.
#[test]
fn tasks_dropped_without_running_do_not_decrement_inhabitants() {
  let rig = Rig::new();
  rig.dispatcher.execute(Runnable::new(|| {})).expect("the first task is taken");
  rig.dispatcher.execute(Runnable::new(|| {})).expect("the second task is taken");
  assert_eq!(rig.dispatcher.inhabitants(), 2);
  rig.dispatcher.terminate();
  assert_eq!(rig.dispatcher.inhabitants(), 2, "unrun dropped tasks must not decrement inhabitants");
  assert!(rig.dispatcher.lifecycle().schedule() == ShutdownSchedule::Unscheduled);
  assert_eq!(rig.factory.shutdowns(), 1);
}

#[test]
fn a_panicking_task_still_decrements_inhabitants_once() {
  let rig = Rig::new();
  rig.dispatcher.execute(Runnable::new(|| panic!("task panic"))).expect("the task is taken");
  assert_eq!(rig.dispatcher.inhabitants(), 1);
  let outcome = catch_unwind(AssertUnwindSafe(|| rig.factory.latest().run_all()));
  assert!(outcome.is_err(), "the task panic propagates");
  assert_eq!(rig.dispatcher.inhabitants(), 0, "RunCleanup detaches even when task.run() panics");
  assert!(rig.dispatcher.lifecycle().schedule() == ShutdownSchedule::Scheduled);
}

// Regression test (#2630): when an inline/caller-runs executor runs
// `invocation.run()` synchronously inside `execute()` and `task.run()` panics,
// `RunCleanup::drop` detaches once and `SubmitGuard::drop` must not detach a
// second time during unwind.
#[test]
fn an_inline_executor_panicking_task_detaches_only_once() {
  struct InlineExecutor;
  impl DispatcherExecutor for InlineExecutor {
    fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
      task.run();
      Ok(())
    }

    fn shutdown(&self) {}
  }
  struct InlineFactory;
  impl DispatcherExecutorFactory for InlineFactory {
    fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(InlineExecutor)
    }

    fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      self.create(name)
    }
  }

  let clock = Arc::new(HandClock { nanos: AtomicU64::new(0) });
  let scheduler =
    Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::clone(&clock) as Arc<dyn Clock>));
  let dispatcher = LazyDispatcherExecutor::new(
    String::from("inline-panic"),
    Arc::new(InlineFactory) as Arc<dyn DispatcherExecutorFactory>,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites {
      scheduler: WeakScheduler::wheel(Arc::downgrade(&scheduler)),
      locks: &SpinLockFactory,
    },
  );
  let attachment = PoolAttachment::shared(&dispatcher);
  assert_eq!(dispatcher.inhabitants(), 1);

  let outcome = catch_unwind(AssertUnwindSafe(|| dispatcher.execute(Runnable::new(|| panic!("inline panic")))));
  assert!(outcome.is_err(), "the inline task panic propagates");
  assert_eq!(dispatcher.inhabitants(), 1, "existing inhabitant must remain intact after single detach");
  drop(attachment);
  assert_eq!(dispatcher.inhabitants(), 0);
}

// Regression test (#2630, AbstractDispatcher.scala:208-218): when
// `DispatcherExecutor::execute` itself panics before calling `task.run()`,
// `SubmitGuard::drop` must still detach the inhabitant so it does not leak.
#[test]
fn an_executor_that_panics_before_running_task_detaches_once() {
  struct PanickingExecutor;
  impl DispatcherExecutor for PanickingExecutor {
    fn execute(&self, _task: Runnable) -> Result<(), ExecutionFailure> {
      panic!("executor.execute panicked before running task");
    }

    fn shutdown(&self) {}
  }
  struct PanickingFactory;
  impl DispatcherExecutorFactory for PanickingFactory {
    fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(PanickingExecutor)
    }

    fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      self.create(name)
    }
  }

  let clock = Arc::new(HandClock { nanos: AtomicU64::new(0) });
  let scheduler =
    Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::clone(&clock) as Arc<dyn Clock>));
  let dispatcher = LazyDispatcherExecutor::new(
    String::from("executor-panic"),
    Arc::new(PanickingFactory) as Arc<dyn DispatcherExecutorFactory>,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites {
      scheduler: WeakScheduler::wheel(Arc::downgrade(&scheduler)),
      locks: &SpinLockFactory,
    },
  );
  let attachment = PoolAttachment::shared(&dispatcher);
  assert_eq!(dispatcher.inhabitants(), 1);

  let outcome = catch_unwind(AssertUnwindSafe(|| dispatcher.execute(Runnable::new(|| {}))));
  assert!(outcome.is_err(), "the executor panic propagates");
  assert_eq!(dispatcher.inhabitants(), 1, "SubmitGuard detaches when execute panics before running task");
  drop(attachment);
  assert_eq!(dispatcher.inhabitants(), 0);
  assert!(dispatcher.lifecycle().schedule() == ShutdownSchedule::Scheduled);
}

// Regression test (#2630): when `execute` returns `Err(refused)` (already
// detached by `SubmitGuard`) and the caller runs `refused.into_task().run()`
// as a fallback (as `Dispatcher.executeTask` tries twice), `run_invocation` must not detach
// a second time or corrupt the inhabitant count.
#[test]
fn running_a_refused_task_after_err_does_not_detach_twice() {
  let rig = Rig::new();
  let attachment = PoolAttachment::shared(&rig.dispatcher);
  let executor = rig.dispatcher.executor().expect("an executor");
  executor.shutdown();

  let ran = Arc::new(AtomicBool::new(false));
  let ran_flag = Arc::clone(&ran);
  let refused = rig
    .dispatcher
    .execute(Runnable::new(move || {
      ran_flag.store(true, Ordering::Release);
    }))
    .expect_err("a shut down executor refuses twice");
  assert_eq!(rig.dispatcher.inhabitants(), 1, "refusal detaches once before Err is returned");

  let ExecutionFailure::Rejected(refused) = refused else { panic!("the shut down executor hands the task back") };
  refused.into_task().run();
  assert!(ran.load(Ordering::Acquire), "fallback run executes the refused task");
  assert_eq!(rig.dispatcher.inhabitants(), 1, "running refused task must not detach a second time");
  drop(attachment);
  assert_eq!(rig.dispatcher.inhabitants(), 0);
}

// Pekko v2.0.0 takes the inhabitant back on any failure of `executeTask`
// (`AbstractDispatcher.scala:208-218`), which tries again after a rejection only
// (`Dispatcher.scala:103-118`). A refused thread is such a failure, although the
// executor keeps the task (#2629).
#[test]
fn a_task_kept_without_a_thread_detaches_when_execute_fails() {
  let rig = Rig::new();
  rig.factory.without_thread.store(true, Ordering::Release);
  let ran = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&ran);
  let failure = rig
    .dispatcher
    .execute(Runnable::new(move || {
      count.fetch_add(1, Ordering::AcqRel);
    }))
    .expect_err("no thread runs the task");
  assert!(matches!(failure, ExecutionFailure::NoThread(_)));
  assert_eq!(rig.factory.latest().tasks.lock().len(), 1, "the kept task is not handed over again");
  assert_eq!(rig.dispatcher.inhabitants(), 0, "the inhabitant leaves before Err is returned");
  assert!(rig.dispatcher.lifecycle().schedule() == ShutdownSchedule::Scheduled);

  let attachment = PoolAttachment::shared(&rig.dispatcher);
  rig.factory.latest().run_all();
  assert_eq!(ran.load(Ordering::Acquire), 1, "the kept task runs once a thread comes");
  assert_eq!(rig.dispatcher.inhabitants(), 1, "the run does not detach a second time");
  drop(attachment);
  assert_eq!(rig.dispatcher.inhabitants(), 0);
}

// A timer the scheduler drops unrun counts as refused.
#[test]
fn a_shutdown_dropped_unrun_shuts_the_idle_executor_down() {
  let mut rig = Rig::new();
  let attachment = PoolAttachment::shared(&rig.dispatcher);
  rig.dispatcher.executor().expect("an executor");
  drop(attachment);
  drop(rig.scheduler.take());
  assert_eq!(rig.factory.shutdowns(), 1);
  assert!(rig.dispatcher.lifecycle().schedule() == ShutdownSchedule::Unscheduled);
}

#[test]
fn creation_started_before_the_last_detach_cannot_install_an_executor() {
  let rig = Rig::new();
  let attachment = PoolAttachment::shared(&rig.dispatcher);
  let clock = Arc::clone(&rig.clock);
  let scheduler = Arc::clone(rig.scheduler.as_ref().unwrap());
  *rig.factory.on_create.lock() = Some(Box::new(move || {
    drop(attachment);
    scheduler.fire_due_tasks(&|| {});
    clock.advance(DEFAULT_SHUTDOWN_TIMEOUT + TICK * 2);
    scheduler.fire_due_tasks(&|| {});
  }));

  assert!(rig.dispatcher.executor().is_none());
  assert_eq!(rig.factory.shutdowns(), 1);
  assert!(rig.dispatcher.current_executor().is_none());
}

#[test]
fn creation_started_before_termination_cannot_install_an_executor() {
  let rig = Rig::new();
  let pool = Arc::new(DispatcherPool::with_dispatchers(
    vec![Arc::clone(&rig.dispatcher)],
    None,
    None,
    Box::new(|_| {}),
    &SpinLockFactory,
  ));
  let _attachment = pool.attach(0).expect("the slot has an inhabitant");
  let pool_weak = Arc::downgrade(&pool);
  *rig.factory.on_create.lock() = Some(Box::new(move || pool_weak.upgrade().unwrap().shutdown()));

  assert!(pool.dispatch(0, Runnable::new(|| {})).is_err(), "the ticket raced with pool shutdown");
  assert!(pool.dispatch(0, Runnable::new(|| {})).is_err(), "mailbox admission stays closed");
  assert_eq!(rig.factory.shutdowns(), 1);
  assert!(rig.dispatcher.current_executor().is_none());
}

#[test]
fn terminate_during_pinned_creation_recreates_executor_and_runs_task() {
  let factory = Arc::new(HeldFactory::default());
  let clock = Arc::new(HandClock { nanos: AtomicU64::new(0) });
  let scheduler =
    Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::clone(&clock) as Arc<dyn Clock>));
  let dispatcher = LazyDispatcherExecutor::pinned(
    String::from("sys-pinned"),
    Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
    None,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites {
      scheduler: WeakScheduler::wheel(Arc::downgrade(&scheduler)),
      locks: &SpinLockFactory,
    },
  );
  let dispatcher_weak = Arc::downgrade(&dispatcher);
  let scheduler_clone = Arc::clone(&scheduler);
  *factory.on_create.lock() = Some(Box::new(move || {
    assert_eq!(scheduler_clone.close(), Ok(()));
    dispatcher_weak.upgrade().expect("dispatcher alive").terminate();
  }));

  let ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&ran);
  dispatcher
    .execute(Runnable::new(move || flag.store(true, Ordering::Release)))
    .expect("attached task must recreate executor after terminate during create_pinned");
  assert_eq!(factory.made(), 2, "stale executor shut down and fresh post-terminate executor created");
  assert_eq!(factory.shutdowns(), 1, "stale pre-terminate executor shut down unused");
  assert_eq!(dispatcher.inhabitants(), 1);

  factory.latest().run_all();
  assert!(ran.load(Ordering::Acquire));
  assert_eq!(dispatcher.inhabitants(), 0);
  assert_eq!(factory.shutdowns(), 2, "post-terminate executor shuts down once task ends");
  assert!(dispatcher.current_executor().is_none());
}

#[test]
fn terminate_while_pinned_creation_has_waiter_recreates_executor_for_both_tasks() {
  finishes_within(dilated(Duration::from_secs(10)), "terminate while pinned creation has waiter", || {
    let factory = Arc::new(HeldFactory::default());
    let clock = Arc::new(HandClock { nanos: AtomicU64::new(0) });
    let scheduler =
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::clone(&clock) as Arc<dyn Clock>));
    let dispatcher = LazyDispatcherExecutor::pinned(
      String::from("sys-pinned"),
      Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
      None,
      DEFAULT_SHUTDOWN_TIMEOUT,
      LazyDispatcherPrerequisites {
        scheduler: WeakScheduler::wheel(Arc::downgrade(&scheduler)),
        locks: &SpinLockFactory,
      },
    );
    let (creating, started) = mpsc::channel();
    let (release, ready) = mpsc::channel();
    *factory.on_create.lock() = Some(Box::new(move || {
      creating.send(()).unwrap();
      ready.recv().unwrap();
    }));

    let ran = Arc::new(AtomicUsize::new(0));
    let ran1 = Arc::clone(&ran);
    let d1 = Arc::clone(&dispatcher);
    let first = thread::spawn(move || {
      d1.execute(Runnable::new(move || {
        ran1.fetch_add(1, Ordering::AcqRel);
      }))
      .expect("creator task must succeed after terminate")
    });
    started.recv().unwrap();

    let ran2 = Arc::clone(&ran);
    let d2 = Arc::clone(&dispatcher);
    let second = thread::spawn(move || {
      d2.execute(Runnable::new(move || {
        ran2.fetch_add(1, Ordering::AcqRel);
      }))
      .expect("waiter task must succeed after terminate")
    });
    while dispatcher.creation_waiters() != Some(1) {
      thread::sleep(dilated(Duration::from_millis(1)));
    }

    assert_eq!(scheduler.close(), Ok(()));
    dispatcher.terminate();
    release.send(()).unwrap();
    first.join().unwrap();
    second.join().unwrap();

    assert_eq!(factory.made(), 2);
    assert_eq!(factory.shutdowns(), 1);
    assert_eq!(dispatcher.inhabitants(), 2);

    factory.latest().run_all();
    assert_eq!(ran.load(Ordering::Acquire), 2);
    assert_eq!(dispatcher.inhabitants(), 0);
    assert_eq!(factory.shutdowns(), 2);
    assert!(dispatcher.current_executor().is_none());
  });
}

struct CapturingScheduler(Mutex<Vec<(Duration, Arc<dyn SchedulerTask>)>>);

impl CapturingScheduler {
  fn fire_all(&self) {
    let tasks = mem::take(&mut *self.0.lock());
    for (_, task) in tasks {
      task.run();
    }
  }
}

impl Scheduler for CapturingScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.0.lock().push((delay, task));
    Ok(Arc::new(AlreadyCancelled::new()) as Arc<dyn Cancellable>)
  }

  fn schedule_with_fixed_delay(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled::new()) as Arc<dyn Cancellable>)
  }
  fn schedule_at_fixed_rate(
    &self,
    _: Duration,
    _: Duration,
    _: Arc<dyn SchedulerTask>,
    _: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Ok(Arc::new(AlreadyCancelled::new()) as Arc<dyn Cancellable>)
  }

  fn max_frequency(&self) -> f64 {
    1.0
  }
}

#[test]
fn lazy_dispatcher_schedules_shutdown_through_custom_scheduler() {
  let factory = Arc::new(HeldFactory::default());
  let custom = Arc::new(CapturingScheduler(Mutex::new(Vec::new())));
  let custom_dyn: Arc<dyn Scheduler> = Arc::clone(&custom) as Arc<dyn Scheduler>;
  let dispatcher = LazyDispatcherExecutor::new(
    String::from("sys-custom-scheduler"),
    Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
    DEFAULT_SHUTDOWN_TIMEOUT,
    LazyDispatcherPrerequisites {
      scheduler: WeakScheduler::custom(Arc::downgrade(&custom_dyn)),
      locks: &SpinLockFactory,
    },
  );
  dispatcher.attach();
  assert!(dispatcher.executor().is_some());
  dispatcher.detach();
  assert_eq!(custom.0.lock().len(), 1);
  assert_eq!(custom.0.lock()[0].0, DEFAULT_SHUTDOWN_TIMEOUT);
  assert_eq!(factory.shutdowns(), 0);
  custom.fire_all();
  assert_eq!(factory.shutdowns(), 1);
  assert!(dispatcher.current_executor().is_none());
}

struct Probe;

impl MailboxCell for Probe {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

/// A mailbox on the dispatcher of a [`Rig`], and what its hand-overs report.
struct Attached {
  rig: Rig,
  /// Keeps the way that a refused mailbox takes back to its dispatcher.
  _manual: Arc<ManualExecutor<Probe>>,
  mailbox: Arc<Mailbox<Probe>>,
  rejections: Arc<AtomicUsize>,
}

impl Attached {
  fn new() -> Self {
    let rig = Rig::new();
    let rejections = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&rejections);
    let rejected = Box::new(move |_| {
      counted.fetch_add(1, Ordering::AcqRel);
    });
    let pool = DispatcherPool::with_dispatchers(
      Vec::from([Arc::clone(&rig.dispatcher)]),
      Some(0),
      None,
      rejected,
      &SpinLockFactory,
    );
    let manual = Arc::new(ManualExecutor::new(0, None, &SpinLockFactory));
    manual.install_pool(pool, Arc::new(NoSystem));
    let mailbox = Mailbox::for_actor(
      Arc::new(UnboundedQueue::new(&SpinLockFactory)),
      RunLimits::new(Throughput::new(1)),
      Arc::downgrade(&manual),
      Mailbox::<Probe>::recording_refused_route(),
    )
    .with_pool_slot(Some(0));
    mailbox.enter_table();
    // No run of these tests takes the message, so the mailbox always has work.
    mailbox.system_enqueue(SystemMessage::Create { failure: None }).expect("the mailbox is open");
    Self { rig, _manual: manual, mailbox: Arc::new(mailbox), rejections }
  }

  /// Hands the mailbox over as a sender does, and returns whether an executor
  /// took it.
  fn hand_over(&self) -> bool {
    Mailbox::try_schedule(&self.mailbox).expect("the mailbox is idle").hand_over().is_none()
  }

  /// Ends the runs that the latest executor holds.
  fn end_runs(&self) {
    self.rig.factory.latest().run_all();
    self.mailbox.set_as_idle();
  }

  /// Lets the dispatcher shut its executor down as an idle one does, while the
  /// mailbox still knows it.
  fn retire_executor(&self) {
    let inhabitants = self.rig.dispatcher.inhabitants();
    (0..inhabitants).for_each(|_| self.rig.dispatcher.detach());
    self.rig.pass_timeout();
    (0..inhabitants).for_each(|_| self.rig.dispatcher.attach());
    assert!(self.rig.dispatcher.current_executor().is_none(), "nobody has asked for another executor yet");
  }
}

// `registerForExecution` reads `executorService` again after a rejection, and
// finds the executor that the delegate has made meanwhile
// (`Dispatcher.scala:52-56, 146-158`, #101).
#[test]
fn a_mailbox_that_knows_a_retired_executor_goes_to_the_new_one() {
  let attached = Attached::new();
  assert!(attached.hand_over());
  attached.end_runs();
  let retired = attached.rig.factory.latest();
  attached.retire_executor();

  assert!(attached.hand_over());

  assert_eq!(attached.rig.factory.made(), 2);
  assert!(retired.tasks.lock().is_empty(), "the retired executor has refused");
  assert_eq!(attached.rig.factory.latest().tasks.lock().len(), 1);
  assert_eq!(attached.rejections.load(Ordering::Acquire), 0, "one refusal is no loss");
  attached.end_runs();
  assert!(attached.hand_over());
  assert_eq!(attached.rig.factory.latest().tasks.lock().len(), 1, "the mailbox has kept the new executor");
  drop(attached.mailbox.close());
}

// After the second rejection `registerForExecution` makes the mailbox idle and
// reports (`Dispatcher.scala:159-165`).
#[test]
fn a_mailbox_whose_new_executor_refuses_as_well_becomes_idle() {
  let attached = Attached::new();
  assert!(attached.hand_over());
  attached.end_runs();
  attached.rig.factory.latest().shut.store(true, Ordering::Release);

  assert!(!attached.hand_over(), "the dispatcher still has the executor that refuses");

  assert_eq!(attached.rig.factory.made(), 1);
  assert_eq!(attached.rejections.load(Ordering::Acquire), 1);
  assert!(!attached.mailbox.has_waiting_run());
  assert!(Mailbox::try_schedule(&attached.mailbox).is_some(), "a later message schedules the mailbox again");
  drop(attached.mailbox.close());
}
