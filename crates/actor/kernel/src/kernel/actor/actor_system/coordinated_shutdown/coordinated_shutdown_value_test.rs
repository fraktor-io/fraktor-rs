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

//! Unit tests of the run of the coordinated shutdown: the calls it makes
//! without a lock held, and what it keeps alive.

mod coordinated_shutdown_mbt_test;

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::error::Error;
use core::future::{poll_fn, ready, Future};
use core::mem;
use core::task::{Poll, Waker};
use core::time::Duration;
use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Mutex;

use super::{finite_duration, CoordinatedShutdown, ShutdownLog, RUNNING_JVM_HOOK};
#[cfg(feature = "blocking-api")]
use super::{CoordinatedShutdownFuture, ProcessExitContext};
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_system::configuration::ShutdownHooksSettings;
use crate::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  ShutdownPhaseConfig, UnknownReason,
};
use crate::kernel::actor::actor_system::system_platform::SystemPlatform;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::actor_system::termination::{TerminationFailure, TerminationFuture};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
#[cfg(feature = "blocking-api")]
use crate::kernel::actor::Terminated;
use crate::kernel::actor::{Actor, ActorContext, Props};
#[cfg(feature = "blocking-api")]
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};
#[cfg(feature = "blocking-api")]
use crate::kernel::tests::dilated;
use crate::kernel::tests::RunningClock;
use crate::kernel::tests::SilentBoundary;
use alloc::collections::VecDeque;
use core::future;
#[cfg(feature = "blocking-api")]
use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};
#[cfg(feature = "blocking-api")]
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{ExecutionFailure, ProcessExit};
use std::panic;
#[cfg(feature = "blocking-api")]
use std::sync::mpsc;
use std::sync::MutexGuard;
use std::thread;
use std::time::Instant;

use crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdownId;
type TaskResult = Result<(), Box<dyn Error + Send + Sync>>;

/// A scheduler whose time moves only when a test advances it.
#[derive(Default)]
struct TestScheduler {
  state: Mutex<SchedulerState>,
}

#[derive(Default)]
struct SchedulerState {
  now: Duration,
  entries: Vec<(Duration, Arc<dyn SchedulerTask>, Arc<TestCancellable>)>,
}

#[derive(Default)]
struct TestCancellable {
  cancelled: AtomicBool,
}

impl Cancellable for TestCancellable {
  fn cancel(&self) -> bool {
    !self.cancelled.swap(true, Ordering::AcqRel)
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(Ordering::Acquire)
  }
}

impl TestScheduler {
  /// Moves the time forward by `by` and runs, outside the lock, each task
  /// that is due and not cancelled.
  fn advance(&self, by: Duration) {
    let now = {
      let mut state = self.state.lock().unwrap();
      state.now += by;
      state.now
    };
    loop {
      let due = {
        let mut state = self.state.lock().unwrap();
        let index = state.entries.iter().position(|(at, _, _)| *at <= now);
        index.map(|index| state.entries.remove(index))
      };
      let Some((_, task, handle)) = due else {
        return;
      };
      if !handle.is_cancelled() {
        task.run();
      }
    }
  }

  fn pending(&self) -> usize {
    self.state.lock().unwrap().entries.iter().filter(|(_, _, handle)| !handle.is_cancelled()).count()
  }
}

impl Scheduler for TestScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let handle = Arc::new(TestCancellable::default());
    let mut state = self.state.lock().unwrap();
    let at = state.now + delay;
    state.entries.push((at, task, Arc::clone(&handle)));
    Ok(handle)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("the shutdown schedules only once")))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("the shutdown schedules only once")))
  }

  fn max_frequency(&self) -> f64 {
    1000.0
  }
}

/// The phases a, b and c, each after the one before it.
fn settings(enabled_b: bool, recover_b: bool, timeout: Duration) -> CoordinatedShutdownSettings {
  let phase = |depends_on: &[&str], recover: bool, enabled: bool| ShutdownPhaseConfig {
    depends_on: depends_on.iter().map(|name| (*name).to_string()).collect::<BTreeSet<_>>(),
    timeout: Some(timeout),
    recover: Some(recover),
    enabled: Some(enabled),
  };
  let config = CoordinatedShutdownConfig {
    phases: BTreeMap::from([
      (String::from("a"), phase(&[], true, true)),
      (String::from("b"), phase(&["a"], recover_b, enabled_b)),
      (String::from("c"), phase(&["a", "b"], true, true)),
    ]),
    ..CoordinatedShutdownConfig::default()
  };
  CoordinatedShutdownSettings::try_from(config).expect("the phases a, b and c are valid")
}

type LogLines = Arc<Mutex<Vec<(LogLevel, String)>>>;

/// A log, and the lines that it writes.
fn recorded_log() -> (LogLines, ShutdownLog) {
  let lines = LogLines::default();
  let recorded = Arc::clone(&lines);
  (lines, Arc::new(move |level, message| recorded.lock().unwrap().push((level, message))))
}

/// A [`TaskExecutor`] that queues submitted tasks until [`drain`](Self::drain)
/// runs them outside the submitter's stack and locks (#1229).
#[derive(Default)]
struct QueuedTaskExecutor {
  tasks: Mutex<VecDeque<Box<dyn FnOnce() + Send>>>,
}

impl QueuedTaskExecutor {
  fn drain(&self) {
    while let Some(task) = self.tasks.lock().unwrap().pop_front() {
      task();
    }
  }
}

impl TaskExecutor for QueuedTaskExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.tasks.lock().unwrap().push_back(task);
    Ok(())
  }
}

fn shutdown_with_executor(
  settings: CoordinatedShutdownSettings,
  scheduler: &Arc<TestScheduler>,
  executor: Arc<dyn TaskExecutor>,
) -> (CoordinatedShutdown, LogLines) {
  let (lines, log) = recorded_log();
  let scheduler: Arc<dyn Scheduler> = Arc::clone(scheduler) as Arc<dyn Scheduler>;
  let boundary: Arc<dyn ShardBoundary> = Arc::new(SilentBoundary);
  let platform = SystemPlatform::read(&Arc::downgrade(&boundary), "test");
  let system = ActorSystem::with_setup("test", boundary, RunningClock::setup()).downgrade();
  (CoordinatedShutdown::new(settings, scheduler, executor, log, system, platform, &SpinLockFactory), lines)
}

fn shutdown_with(
  settings: CoordinatedShutdownSettings,
  scheduler: &Arc<TestScheduler>,
) -> (CoordinatedShutdown, LogLines) {
  shutdown_with_executor(settings, scheduler, Arc::new(InlineTaskExecutor::new()))
}

fn shutdown() -> (CoordinatedShutdown, Arc<TestScheduler>) {
  let scheduler = Arc::new(TestScheduler::default());
  let (shutdown, _) = shutdown_with(settings(true, true, Duration::from_millis(200)), &scheduler);
  (shutdown, scheduler)
}

/// A future that ends when `complete` is called on its slot, and records
/// whether the result it returned was a success.
#[derive(Clone, Default)]
struct Completion {
  slot: Arc<Mutex<(Option<TaskResult>, Option<Waker>)>>,
  returned: Arc<Mutex<Option<bool>>>,
}

impl Completion {
  fn future(&self) -> impl Future<Output = TaskResult> + Send + 'static {
    let slot = Arc::clone(&self.slot);
    let returned = Arc::clone(&self.returned);
    poll_fn(move |context| {
      let mut slot = slot.lock().unwrap();
      match slot.0.take() {
        | Some(result) => {
          *returned.lock().unwrap() = Some(result.is_ok());
          Poll::Ready(result)
        },
        | None => {
          slot.1 = Some(context.waker().clone());
          Poll::Pending
        },
      }
    })
  }

  /// Whether the future returned a success, once it has returned.
  fn returned(&self) -> Option<bool> {
    *self.returned.lock().unwrap()
  }

  fn complete(&self, result: TaskResult) {
    let waker = {
      let mut slot = self.slot.lock().unwrap();
      slot.0 = Some(result);
      slot.1.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Completes the slot and calls `waker.wake()` while still holding the
  /// future's mutex, proving that `wake()` never polls synchronously (#1229).
  fn complete_under_lock(&self, result: TaskResult) {
    let mut slot = self.slot.lock().unwrap();
    slot.0 = Some(result);
    if let Some(waker) = slot.1.take() {
      waker.wake();
    }
  }
}

#[test]
fn a_phase_timeout_is_written_as_a_scala_finite_duration() {
  assert_eq!(finite_duration(Duration::from_millis(1)), "1 millisecond");
  assert_eq!(finite_duration(Duration::from_millis(100)), "100 milliseconds");
  assert_eq!(finite_duration(Duration::from_secs(5)), "5000 milliseconds");
}

#[test]
fn a_task_may_add_cancel_and_run_from_its_function_and_its_future() {
  let (shutdown, _scheduler) = shutdown();
  let shutdown = Arc::new(shutdown);
  let ran = Arc::new(Mutex::new(Vec::new()));
  let victim = {
    let ran = Arc::clone(&ran);
    shutdown
      .add_cancellable_task("b", "victim", move || {
        ran.lock().unwrap().push("victim");
        ready(TaskResult::Ok(()))
      })
      .unwrap()
  };
  let weak = Arc::downgrade(&shutdown);
  let from_future = Arc::clone(&ran);
  shutdown
    .add_task("a", "registrar", move || {
      let shutdown = weak.upgrade().expect("the shutdown runs");
      assert!(victim.cancel(), "a pending task is cancelled from a running task's function");
      let again = shutdown.run(UnknownReason);
      assert!(!again.is_completed(), "a run from a task returns the run that is going on");
      async move {
        shutdown
          .add_task("c", "late", move || {
            from_future.lock().unwrap().push("late");
            ready(TaskResult::Ok(()))
          })
          .unwrap();
        TaskResult::Ok(())
      }
    })
    .unwrap();

  let run = shutdown.run(UnknownReason);

  assert!(matches!(run.result(), Some(Ok(()))), "the run ends: {run:?}");
  assert_eq!(*ran.lock().unwrap(), ["late"]);
}

#[test]
fn a_waker_called_while_its_future_is_polled_polls_it_again() {
  let (shutdown, _scheduler) = shutdown();
  let polls = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&polls);
  shutdown
    .add_task("a", "self-waking", move || {
      poll_fn(move |context| {
        if counted.fetch_add(1, Ordering::AcqRel) == 0 {
          context.waker().wake_by_ref();
          Poll::Pending
        } else {
          Poll::Ready(TaskResult::Ok(()))
        }
      })
    })
    .unwrap();

  let run = shutdown.run(UnknownReason);

  assert!(matches!(run.result(), Some(Ok(()))), "the run ends: {run:?}");
  assert_eq!(polls.load(Ordering::Acquire), 2);
}

#[test]
fn a_task_that_ends_on_another_thread_drives_the_next_phase() {
  let (shutdown, scheduler) = shutdown();
  let completion = Completion::default();
  let first = completion.clone();
  shutdown.add_task("a", "remote", move || first.future()).unwrap();
  let second_ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&second_ran);
  shutdown
    .add_task("b", "after", move || {
      flag.store(true, Ordering::Release);
      ready(TaskResult::Ok(()))
    })
    .unwrap();

  let run = shutdown.run(UnknownReason);
  assert!(!run.is_completed());
  assert_eq!(scheduler.pending(), 1, "phase a waits with its timeout scheduled");

  thread::spawn(move || completion.complete(Ok(()))).join().unwrap();

  assert!(second_ran.load(Ordering::Acquire));
  assert!(matches!(run.result(), Some(Ok(()))), "the run ends: {run:?}");
  assert_eq!(scheduler.pending(), 0, "the timeout of the ended phase is cancelled");
}

/// Cancels another task while it is dropped, which needs the registry.
struct CancelOnDrop(Arc<Mutex<Option<Arc<dyn Cancellable>>>>);

impl Drop for CancelOnDrop {
  fn drop(&mut self) {
    if let Some(other) = self.0.lock().unwrap().take() {
      other.cancel();
    }
  }
}

#[test]
fn a_cancelled_function_is_dropped_after_the_locks_are_released() {
  let (shutdown, _scheduler) = shutdown();
  let other = shutdown.add_cancellable_task("a", "other", || ready(TaskResult::Ok(()))).unwrap();
  let slot = Arc::new(Mutex::new(Some(Arc::clone(&other))));
  let guard = CancelOnDrop(Arc::clone(&slot));
  let task = shutdown
    .add_cancellable_task("a", "dropping", move || {
      let _guard = &guard;
      ready(TaskResult::Ok(()))
    })
    .unwrap();

  assert!(task.cancel());

  assert!(other.is_cancelled(), "the dropped function cancelled the other task");
  assert!(shutdown.shared.registry.tasks("a").unwrap().is_empty());
}

#[test]
fn dropping_the_shutdown_releases_its_pending_tasks_and_their_handles_hold_no_registry() {
  let (shutdown, _scheduler) = shutdown();
  let marker = Arc::new(());
  let held = Arc::clone(&marker);
  let handle = shutdown
    .add_cancellable_task("a", "held", move || {
      let _held = &held;
      ready(TaskResult::Ok(()))
    })
    .unwrap();
  let shared = Arc::downgrade(&shutdown.shared);
  let registry = Arc::downgrade(&shutdown.shared.registry);

  drop(shutdown);

  assert!(shared.upgrade().is_none(), "a task handle does not keep the shutdown alive");
  assert!(registry.upgrade().is_none(), "a task handle does not keep the registry alive");
  assert_eq!(Arc::strong_count(&marker), 2, "the handle still owns the pending task's function");
  assert!(handle.cancel(), "a pending task is cancelled after its shutdown is gone");
  assert_eq!(Arc::strong_count(&marker), 1, "the cancellation dropped the function");
}

#[test]
fn a_run_that_ends_leaves_no_reference_from_its_scheduler_or_wakers() {
  let scheduler = Arc::new(TestScheduler::default());
  let (shutdown, lines) = shutdown_with(settings(true, true, Duration::from_millis(200)), &scheduler);
  let completion = Completion::default();
  let pending = completion.clone();
  shutdown.add_task("a", "never", move || pending.future()).unwrap();
  let run = shutdown.run(UnknownReason);
  let shared = Arc::downgrade(&shutdown.shared);

  scheduler.advance(Duration::from_millis(200));

  assert!(matches!(run.result(), Some(Ok(()))), "the phase recovered from its timeout: {run:?}");
  assert!(lines
    .lock()
    .unwrap()
    .contains(&(LogLevel::Warning, String::from("Coordinated shutdown phase [a] timed out after 200 milliseconds"))));
  drop(shutdown);
  assert!(shared.upgrade().is_none(), "the waker of the pending task holds the shutdown weakly");
  completion.complete(Ok(()));
}

#[test]
fn a_task_added_after_the_run_ended_is_not_kept() {
  let (shutdown, _scheduler) = shutdown();
  let shutdown = Arc::new(shutdown);
  let run = shutdown.run(UnknownReason);
  assert!(matches!(run.result(), Some(Ok(()))), "the run ends: {run:?}");
  let held = Arc::clone(&shutdown);
  shutdown
    .add_task("a", "late", move || {
      let _held = &held;
      ready(TaskResult::Ok(()))
    })
    .unwrap();
  let shared = Arc::downgrade(&shutdown.shared);

  drop(shutdown);

  assert!(shared.upgrade().is_none(), "the late task's function, which holds the shutdown, was dropped");
}

#[test]
fn a_panic_while_driving_leaves_the_run_drivable() {
  let scheduler = Arc::new(TestScheduler::default());
  let panicked_once = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&panicked_once);
  let log: ShutdownLog = Arc::new(move |level, _message| {
    assert!(level != LogLevel::Warning || flag.swap(true, Ordering::AcqRel), "the log panics");
  });
  let boundary: Arc<dyn ShardBoundary> = Arc::new(SilentBoundary);
  let platform = SystemPlatform::read(&Arc::downgrade(&boundary), "test");
  let system = ActorSystem::with_setup("test", boundary, RunningClock::setup()).downgrade();
  let shutdown = CoordinatedShutdown::new(
    settings(true, true, Duration::from_millis(200)),
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    Arc::new(InlineTaskExecutor::new()),
    log,
    system,
    platform,
    &SpinLockFactory,
  );
  let held = Completion::default();
  let holder = held.clone();
  shutdown.add_task("a", "holds", move || holder.future()).unwrap();
  shutdown.add_task("a", "fails", || ready(Err::<(), Box<dyn Error + Send + Sync>>("boom".into()))).unwrap();
  let waiting = Completion::default();
  let waits = waiting.clone();
  waiting.complete(Ok(()));
  shutdown.add_task("a", "waits", move || waits.future()).unwrap();

  let run = shutdown.run(UnknownReason);

  assert!(panicked_once.load(Ordering::Acquire), "the warning of the failed task panicked out of the drive");
  assert!(run.result().is_none(), "the run goes on: {run:?}");
  assert!(!shutdown.shared.driver.with(|driver| driver.driving), "the unwound drive gave up the driving");
  assert_eq!(waiting.returned(), None, "the poll of `waits` was still queued");
  held.complete(Ok(()));
  assert_eq!(waiting.returned(), Some(true), "the next wake drove the poll that was left queued");
  let run = shutdown.run(UnknownReason);
  assert!(matches!(run.result(), Some(Ok(()))), "the run ended without waiting for the timeout: {run:?}");
}

#[test]
fn a_panic_in_a_task_is_the_failure_of_the_task() {
  let scheduler = Arc::new(TestScheduler::default());
  let (shutdown, lines) = shutdown_with(settings(true, false, Duration::from_millis(200)), &scheduler);
  shutdown.add_task("a", "throws", || -> future::Ready<TaskResult> { panic!("thrown") }).unwrap();
  shutdown.add_task("a", "polls", || poll_fn(|_| -> Poll<TaskResult> { panic!("polled") })).unwrap();
  shutdown.add_task("b", "fails", || poll_fn(|_| -> Poll<TaskResult> { panic!("not recovered") })).unwrap();

  let run = shutdown.run(UnknownReason);

  let lines = lines.lock().unwrap().clone();
  assert!(lines.contains(&(
    LogLevel::Warning,
    String::from("Task [throws] in phase [a] threw an exception before its future could be constructed: thrown")
  )));
  assert!(lines.contains(&(LogLevel::Warning, String::from("Task [polls] failed in phase [a]: polled"))));
  match run.result() {
    | Some(Err(error)) => assert_eq!(error.to_string(), "not recovered"),
    | other => panic!("the panic in phase b, which does not recover, fails the run: {other:?}"),
  }
  assert_eq!(scheduler.pending(), 0, "no phase waits for its timeout");
}

#[test]
fn a_cancelled_timeout_kept_by_the_scheduler_does_not_keep_the_shutdown() {
  let (shutdown, scheduler) = shutdown();
  let completion = Completion::default();
  let pending = completion.clone();
  shutdown.add_task("a", "ends", move || pending.future()).unwrap();
  let run = shutdown.run(UnknownReason);
  completion.complete(Ok(()));
  assert!(matches!(run.result(), Some(Ok(()))), "the run ends: {run:?}");
  assert_eq!(scheduler.state.lock().unwrap().entries.len(), 1, "the scheduler still holds the cancelled timeout");
  let shared = Arc::downgrade(&shutdown.shared);

  drop(shutdown);

  assert!(shared.upgrade().is_none(), "the timeout holds the shutdown weakly");
}

/// The timeout of phase b fires while the last task of b is polled, and the
/// task then ends: the timeout came first, so the phase times out.
#[test]
fn a_timeout_that_fires_while_a_task_is_polled_wins_over_its_end() {
  let scheduler = Arc::new(TestScheduler::default());
  let (shutdown, _) = shutdown_with(settings(true, false, Duration::from_millis(200)), &scheduler);
  let polls = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&polls);
  let timers = Arc::clone(&scheduler);
  shutdown
    .add_task("b", "late", move || {
      poll_fn(move |context| {
        if counted.fetch_add(1, Ordering::AcqRel) == 0 {
          let waker = context.waker().clone();
          let task: Arc<dyn SchedulerTask> = Arc::new(FnSchedulerTask::new(move || waker.wake_by_ref()));
          timers.schedule_once(Duration::from_millis(100), task, Arc::new(InlineTaskExecutor::new())).unwrap();
          return Poll::Pending;
        }
        timers.advance(Duration::from_millis(100));
        Poll::Ready(TaskResult::Ok(()))
      })
    })
    .unwrap();
  shutdown.add_task("c", "after", || ready(TaskResult::Ok(()))).unwrap();

  let run = shutdown.run(UnknownReason);
  scheduler.advance(Duration::from_millis(100));

  assert_eq!(polls.load(Ordering::Acquire), 2);
  match run.result() {
    | Some(Err(error)) => {
      assert!(error.downcast_ref::<crate::kernel::routing::TimeoutError>().is_some(), "{error}");
    },
    | other => panic!("the phase that does not recover times out: {other:?}"),
  }
}

/// `coordinatedShutdownTerminationWatcher` receives `Terminated` while the
/// system's permit is held; its wake must only queue the drive so the next
/// phase (`actor-system-terminate`) runs after the permit is released,
/// preventing `already borrowed` panics on `no_std` hosts with
/// `context_id = None` (#1229).
#[test]
fn termination_watcher_wake_runs_next_phase_outside_executor_permit() {
  struct QueueBoundary(Mutex<VecDeque<Envelope>>, Instant);

  impl ShardBoundary for QueueBoundary {
    fn close(&self) {
      self.0.lock().unwrap().clear();
    }

    fn monotonic_time(&self) -> Option<Duration> {
      Some(self.1.elapsed())
    }
  }

  struct Idle;

  impl Actor for Idle {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let mut system = ActorSystem::new(
    "CoordinatedShutdownNoReenterPermit",
    Arc::new(QueueBoundary(Mutex::new(VecDeque::new()), Instant::now())),
  );
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = system.actor_of(Props::new(|| Idle));
  system.run_until_idle();
  co.add_actor_termination_task("before-actor-system-terminate", "watch-idle", &actor, None).unwrap();

  let weak = system.downgrade();
  let watched = actor.clone();
  let permit_was_free = Arc::new(AtomicBool::new(false));
  let observed = Arc::clone(&permit_was_free);
  co.add_task("actor-system-terminate", "check-permit-free", move || {
    // Calling `weak.is_actor_terminated(&watched)` from another thread acquires
    // the permit without same-thread reentry; it panics with `already borrowed`
    // if the waking `FunctionRef` held the permit across the phase transition.
    let free = thread::scope(|scope| {
      scope
        .spawn(|| panic::catch_unwind(panic::AssertUnwindSafe(|| weak.is_actor_terminated(&watched))).is_ok())
        .join()
        .unwrap()
    });
    observed.store(free, Ordering::SeqCst);
    ready(TaskResult::Ok(()))
  })
  .unwrap();

  let result = co.run(UnknownReason);
  system.run_until_idle();
  assert!(!result.is_completed(), "shutdown waits for the watched actor");

  system.stop(&actor);
  system.run_until_idle();

  assert!(permit_was_free.load(Ordering::SeqCst), "actor-system-terminate ran while the system permit was released");
  assert!(matches!(result.result(), Some(Ok(()))), "the run completed cleanly: {result:?}");
  assert!(system.when_terminated().is_completed(), "the system terminated cleanly");
}

type HookFn = Box<dyn FnOnce() + Send + 'static>;

struct RecordingShutdownHooks {
  next_id: AtomicUsize,
  in_progress: AtomicBool,
  reenter_target: Mutex<Option<Weak<CoordinatedShutdown>>>,
  reentered: AtomicUsize,
  hooks: Mutex<BTreeMap<ShutdownHookId, HookFn>>,
}

impl RecordingShutdownHooks {
  fn new() -> Self {
    Self {
      next_id: AtomicUsize::new(1),
      in_progress: AtomicBool::new(false),
      reenter_target: Mutex::new(None),
      reentered: AtomicUsize::new(0),
      hooks: Mutex::new(BTreeMap::new()),
    }
  }

  fn count(&self) -> usize {
    self.hooks.lock().unwrap().len()
  }

  /// Runs every registered hook, as the host does when the process begins
  /// shutting down.
  fn run_all(&self) {
    let hooks = mem::take(&mut *self.hooks.lock().unwrap());
    for hook in hooks.into_values() {
      hook();
    }
  }

  fn maybe_reenter(&self) {
    if let Some(co) = self.reenter_target.lock().unwrap().as_ref().and_then(Weak::upgrade) {
      drop(co.shutdown_reason());
      self.reentered.fetch_add(1, Ordering::AcqRel);
    }
  }
}

impl ShutdownHooks for RecordingShutdownHooks {
  fn add_hook(&self, _name: &str, hook: HookFn) -> Result<ShutdownHookId, ShutdownHookError> {
    if self.in_progress.load(Ordering::Acquire) {
      return Err(ShutdownHookError::ShutdownInProgress);
    }
    let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel) as u64);
    self.hooks.lock().unwrap().insert(id, hook);
    self.maybe_reenter();
    Ok(id)
  }

  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    if self.in_progress.load(Ordering::Acquire) {
      return Err(ShutdownHookError::ShutdownInProgress);
    }
    let removed = self.hooks.lock().unwrap().remove(&id).is_some();
    self.maybe_reenter();
    Ok(removed)
  }
}

struct HooksBoundary(Arc<dyn ShutdownHooks>, Instant);

impl ShardBoundary for HooksBoundary {
  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    Some(Arc::clone(&self.0))
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.1.elapsed())
  }
}

#[test]
fn add_cancellable_jvm_shutdown_hook_handles_missing_registry_started_run_and_shutdown_in_progress() {
  let scheduler = Arc::new(TestScheduler::default());
  let (no_hooks, _lines) = shutdown_with(settings(true, true, Duration::from_secs(1)), &scheduler);
  let missing = no_hooks.add_cancellable_jvm_shutdown_hook(|| {});
  assert!(missing.is_cancelled());
  assert!(!missing.cancel());

  let hooks = Arc::new(RecordingShutdownHooks::new());
  let lines: LogLines = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&lines);
  let log: ShutdownLog = Arc::new(move |level, message| recorded.lock().unwrap().push((level, message)));
  let hooks_boundary: Arc<dyn ShardBoundary> =
    Arc::new(HooksBoundary(Arc::clone(&hooks) as Arc<dyn ShutdownHooks>, Instant::now()));
  let platform = SystemPlatform::read(&Arc::downgrade(&hooks_boundary), "hook-test");
  let system = ActorSystem::with_setup("hook-test", Arc::new(SilentBoundary), RunningClock::setup()).downgrade();
  let shutdown = CoordinatedShutdown::new(
    settings(true, true, Duration::from_secs(1)),
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    Arc::new(InlineTaskExecutor::new()),
    log,
    system,
    platform,
    &SpinLockFactory,
  );

  let handle = shutdown.add_cancellable_jvm_shutdown_hook(|| {});
  assert_eq!(hooks.count(), 1);
  assert!(!handle.is_cancelled());

  hooks.in_progress.store(true, Ordering::Release);
  assert!(!handle.cancel(), "remove_hook returning ShutdownInProgress yields false");
  assert!(!handle.is_cancelled());
  let rejected = shutdown.add_cancellable_jvm_shutdown_hook(|| {});
  assert!(rejected.is_cancelled());
  assert!(lines
    .lock()
    .unwrap()
    .iter()
    .any(|(level, msg)| *level == LogLevel::Warning && msg.contains("Could not addJvmShutdownHook")));

  hooks.in_progress.store(false, Ordering::Release);
  assert!(handle.cancel());
  assert!(handle.is_cancelled());
  assert!(!handle.cancel(), "second cancel returns false");
  assert_eq!(hooks.count(), 0);

  let run_future = shutdown.run(UnknownReason);
  assert!(run_future.is_completed());
  let after_run = shutdown.add_cancellable_jvm_shutdown_hook(|| {});
  assert!(after_run.is_cancelled());
  assert_eq!(hooks.count(), 0);
}

#[test]
fn first_extension_access_after_termination_cleans_up_system_hook_immediately() {
  // Cleanup is skipped while `RUNNING_JVM_HOOK` holds, so keep the flag
  // clear for this test.
  let _lock = RUNNING_JVM_HOOK_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let hooks = Arc::new(RecordingShutdownHooks::new());
  let config = CoordinatedShutdownConfig {
    run_by_shutdown_hook: true,
    run_by_actor_system_terminate: false,
    ..CoordinatedShutdownConfig::default()
  };
  let setup = ActorSystemSetup::empty()
    .with_setup(CoordinatedShutdownSettings::try_from(config).unwrap())
    .with_setup(ShutdownHooksSettings::new(true));
  let mut system = ActorSystem::with_setup(
    "post-term-first-access",
    Arc::new(HooksBoundary(Arc::clone(&hooks) as Arc<dyn ShutdownHooks>, Instant::now())),
    setup,
  );
  system.terminate();
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
  assert_eq!(hooks.count(), 0);

  let co = system.register_extension(&CoordinatedShutdownId).expect("extension created after termination");
  assert_eq!(hooks.count(), 0, "system hook must be removed via RejectedExecutionError fallback");
  assert!(co.shutdown_reason().is_none());
}

#[test]
fn unexecuted_drop_and_callback_reentrancy_leave_no_leaks_or_deadlocks() {
  let _hook_guard = RunningJvmHookGuard::cleared();
  let reentrant = Arc::new(RecordingShutdownHooks::new());
  let mut system = ActorSystem::new(
    "reentrant-hooks",
    Arc::new(HooksBoundary(Arc::clone(&reentrant) as Arc<dyn ShutdownHooks>, Instant::now())),
  );
  let co = system.register_extension(&CoordinatedShutdownId).expect("extension created");
  *reentrant.reenter_target.lock().unwrap() = Some(Arc::downgrade(&co));
  let handle = co.add_cancellable_jvm_shutdown_hook(|| {});
  assert!(handle.cancel());
  assert_eq!(reentrant.reentered.load(Ordering::Acquire), 2);

  // Extension is released while the registry still retains an unexecuted user hook.
  let recording = Arc::new(RecordingShutdownHooks::new());
  let weak_co = {
    let mut sys2 = ActorSystem::new(
      "drop-hooks",
      Arc::new(HooksBoundary(Arc::clone(&recording) as Arc<dyn ShutdownHooks>, Instant::now())),
    );
    let co2 = sys2.register_extension(&CoordinatedShutdownId).expect("extension created");
    co2.add_jvm_shutdown_hook(|| {});
    assert_eq!(recording.count(), 2);
    Arc::downgrade(&co2)
  };
  assert_eq!(recording.count(), 1, "system hook is cancelled on drop while unexecuted user hook remains");
  assert!(
    weak_co.upgrade().is_none(),
    "CoordinatedShutdown must be released while registry still retains unexecuted user hook"
  );
  recording.hooks.lock().unwrap().clear();
  assert_eq!(recording.count(), 0);
}

#[test]
fn explicit_callback_discard_drops_unexecuted_hook_without_leaking() {
  let _hook_guard = RunningJvmHookGuard::cleared();
  let recording = Arc::new(RecordingShutdownHooks::new());
  let mut system = ActorSystem::new(
    "discard-hooks",
    Arc::new(HooksBoundary(Arc::clone(&recording) as Arc<dyn ShutdownHooks>, Instant::now())),
  );
  let co = system.register_extension(&CoordinatedShutdownId).expect("extension created");
  let handle = co.add_cancellable_jvm_shutdown_hook(|| {});
  assert_eq!(recording.count(), 2);

  recording.hooks.lock().unwrap().clear();
  assert_eq!(recording.count(), 0);
  assert!(!handle.cancel(), "discarded hook cannot be removed again");

  system.terminate();
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
  assert_eq!(recording.count(), 0);
}

#[test]
fn discarded_duplicate_extension_candidate_cancels_its_system_hook() {
  let _hook_guard = RunningJvmHookGuard::cleared();
  struct RacingHooks {
    next_id: AtomicUsize,
    hooks: Mutex<BTreeMap<ShutdownHookId, HookFn>>,
    race_system: Mutex<Option<Arc<ActorSystem>>>,
    raced: AtomicBool,
  }

  impl RacingHooks {
    fn new() -> Self {
      Self {
        next_id: AtomicUsize::new(1),
        hooks: Mutex::new(BTreeMap::new()),
        race_system: Mutex::new(None),
        raced: AtomicBool::new(false),
      }
    }

    fn count(&self) -> usize {
      self.hooks.lock().unwrap().len()
    }
  }

  impl ShutdownHooks for RacingHooks {
    fn add_hook(&self, _name: &str, hook: HookFn) -> Result<ShutdownHookId, ShutdownHookError> {
      let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel) as u64);
      self.hooks.lock().unwrap().insert(id, hook);
      if !self.raced.swap(true, Ordering::AcqRel) {
        let target = self.race_system.lock().unwrap().take();
        if let Some(target) = target {
          // Simulates two concurrent first `terminate()` calls creating separate
          // `CoordinatedShutdown` candidates before publication picks one winner.
          drop(target.terminate());
        }
      }
      Ok(id)
    }

    fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
      Ok(self.hooks.lock().unwrap().remove(&id).is_some())
    }
  }

  let hooks = Arc::new(RacingHooks::new());
  let system = Arc::new(ActorSystem::new(
    "duplicate-candidate",
    Arc::new(HooksBoundary(Arc::clone(&hooks) as Arc<dyn ShutdownHooks>, Instant::now())),
  ));
  *hooks.race_system.lock().unwrap() = Some(Arc::clone(&system));

  drop(system.terminate());
  assert!(hooks.raced.load(Ordering::Acquire), "race must have triggered a duplicate candidate");
  system.downgrade().run_until_idle();
  assert!(system.when_terminated().is_completed());
  assert_eq!(hooks.count(), 0, "discarded duplicate candidate must not leak its system shutdown hook");
}

static RUNNING_JVM_HOOK_TEST_LOCK: Mutex<()> = Mutex::new(());

struct RunningJvmHookGuard {
  _lock: MutexGuard<'static, ()>,
}

impl RunningJvmHookGuard {
  fn active() -> Self {
    Self::holding(true)
  }

  fn cleared() -> Self {
    Self::holding(false)
  }

  fn holding(running: bool) -> Self {
    let lock = RUNNING_JVM_HOOK_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    RUNNING_JVM_HOOK.store(running, Ordering::SeqCst);
    Self { _lock: lock }
  }
}

impl Drop for RunningJvmHookGuard {
  fn drop(&mut self) {
    RUNNING_JVM_HOOK.store(false, Ordering::SeqCst);
  }
}

#[derive(Default)]
struct RecordingProcessExit {
  codes: Mutex<Vec<i32>>,
}

impl RecordingProcessExit {
  fn codes(&self) -> Vec<i32> {
    self.codes.lock().unwrap().clone()
  }
}

impl ProcessExit for RecordingProcessExit {
  fn exit(&self, exit_code: i32) {
    self.codes.lock().unwrap().push(exit_code);
  }
}

#[cfg(feature = "blocking-api")]
struct StdThreads;

/// Runs each thread's task on the caller, before the caller goes on.
#[cfg(feature = "blocking-api")]
struct InlineThreads;

#[cfg(feature = "blocking-api")]
impl ThreadSpawner for InlineThreads {
  fn spawn(&self, _name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    task();
    Ok(())
  }
}

#[cfg(feature = "blocking-api")]
impl ThreadSpawner for StdThreads {
  fn spawn(&self, _name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    let _handle = thread::spawn(task);
    Ok(())
  }
}

struct ExitRecordingBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  process_exit: Arc<dyn ProcessExit>,
  hooks: Option<Arc<RecordingShutdownHooks>>,
  #[cfg(feature = "blocking-api")]
  threads: Option<Arc<dyn ThreadSpawner>>,
}

impl ExitRecordingBoundary {
  fn new(process_exit: Arc<dyn ProcessExit>) -> Self {
    Self {
      queue: Mutex::new(VecDeque::new()),
      process_exit,
      hooks: None,
      #[cfg(feature = "blocking-api")]
      threads: None,
    }
  }

  fn with_hooks(process_exit: Arc<dyn ProcessExit>, hooks: Arc<RecordingShutdownHooks>) -> Self {
    Self { hooks: Some(hooks), ..Self::new(process_exit) }
  }

  #[cfg(feature = "blocking-api")]
  fn with_threads(process_exit: Arc<dyn ProcessExit>, threads: Arc<dyn ThreadSpawner>) -> Self {
    Self { threads: Some(threads), ..Self::new(process_exit) }
  }
}

impl ShardBoundary for ExitRecordingBoundary {
  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::clone(&self.process_exit))
  }

  #[cfg(feature = "blocking-api")]
  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.threads.clone()
  }

  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    self.hooks.as_ref().map(|hooks| Arc::clone(hooks) as Arc<dyn ShutdownHooks>)
  }

  fn close(&self) {
    self.queue.lock().unwrap().clear();
  }
}

/// Runs a shutdown that ends the system and exits the process. Its last phase
/// times out at once and recovers when `recovers` holds.
#[cfg(feature = "blocking-api")]
fn run_timeout_exit_case(
  name: &str,
  exit_code: i32,
  recovers: bool,
  boundary: Arc<dyn ShardBoundary>,
) -> (CoordinatedShutdownFuture, LogLines, ActorSystem) {
  let mut config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: true,
    exit_code,
    ..CoordinatedShutdownConfig::default()
  };
  config.phases.insert(
    String::from("actor-system-terminate"),
    ShutdownPhaseConfig {
      depends_on: BTreeSet::new(),
      timeout: Some(Duration::ZERO),
      recover: Some(recovers),
      enabled: Some(true),
    },
  );
  let settings = CoordinatedShutdownSettings::try_from(config).unwrap();
  let platform = SystemPlatform::read(&Arc::downgrade(&boundary), name);
  let mut system = ActorSystem::with_setup(name, boundary, RunningClock::setup());
  let scheduler = Arc::new(TestScheduler::default());
  let (lines, log) = recorded_log();
  let co = CoordinatedShutdown::new(
    settings,
    Arc::clone(&scheduler) as Arc<dyn Scheduler>,
    Arc::new(InlineTaskExecutor::new()),
    log,
    system.downgrade(),
    platform,
    &SpinLockFactory,
  );
  co.init_phase_actor_system_terminate(TerminationFuture::new());
  let run = co.run(UnknownReason);
  system.run_until_idle();
  (run, lines, system)
}

#[test]
fn a_run_started_by_the_system_hook_terminates_without_exiting_the_process() {
  let _hook_guard = RunningJvmHookGuard::cleared();
  let exit_recorder = Arc::new(RecordingProcessExit::default());
  let hooks = Arc::new(RecordingShutdownHooks::new());
  let config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: true,
    exit_code: 7,
    run_by_shutdown_hook: true,
    ..CoordinatedShutdownConfig::default()
  };
  let setup = RunningClock::setup()
    .with_setup(CoordinatedShutdownSettings::try_from(config).unwrap())
    .with_setup(ShutdownHooksSettings::new(true));
  let mut system = ActorSystem::with_setup(
    "hookRunNoExit",
    Arc::new(ExitRecordingBoundary::with_hooks(Arc::clone(&exit_recorder) as Arc<dyn ProcessExit>, Arc::clone(&hooks))),
    setup,
  );
  let co = system.register_extension(&CoordinatedShutdownId).unwrap();
  assert_eq!(hooks.count(), 1, "the system hook is registered");
  hooks.run_all();
  system.run_until_idle();
  assert!(co.shutdown_reason().is_some(), "the system hook started a run");
  assert!(system.when_terminated().is_completed());
  assert!(exit_recorder.codes().is_empty(), "a run started by the system hook must not exit the process again");
}

fn run_with_active_hook(name: &str, config: CoordinatedShutdownConfig) -> (bool, Vec<i32>) {
  let _hook_guard = RunningJvmHookGuard::active();
  let exit_recorder = Arc::new(RecordingProcessExit::default());
  let settings = CoordinatedShutdownSettings::try_from(config).unwrap();
  let mut system = ActorSystem::with_setup(
    name,
    Arc::new(ExitRecordingBoundary::new(Arc::clone(&exit_recorder) as Arc<dyn ProcessExit>)),
    RunningClock::setup().with_setup(settings),
  );
  let co = system.register_extension(&CoordinatedShutdownId).unwrap();
  let result = co.run(UnknownReason);
  system.run_until_idle();
  assert!(matches!(result.result(), Some(Ok(()))));
  (system.when_terminated().is_completed(), exit_recorder.codes())
}

#[test]
fn exit_process_is_skipped_when_running_jvm_hook_is_true_with_terminate_on() {
  let config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: true,
    exit_code: 42,
    ..CoordinatedShutdownConfig::default()
  };
  let (terminated, codes) = run_with_active_hook("exitSkippedHookOn", config);
  assert!(terminated);
  assert!(codes.is_empty(), "process exit must be skipped while shutdown hook is running");
}

#[test]
fn exit_process_runs_at_once_when_running_jvm_hook_is_true_with_terminate_off() {
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: false,
    terminate_actor_system: false,
    exit_process: true,
    exit_code: 7,
    ..CoordinatedShutdownConfig::default()
  };
  let (terminated, codes) = run_with_active_hook("exitAtOnceHookOff", config);
  assert!(!terminated);
  assert_eq!(codes, [7], "with termination off the original exits even while a hook runs");
}

#[cfg(feature = "blocking-api")]
#[test]
fn timeout_exit_waiter_exits_when_system_termination_exceeds_phase_timeout() {
  let _lock = RUNNING_JVM_HOOK_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let (tx, rx) = mpsc::channel();
  struct ChannelProcessExit(Mutex<mpsc::Sender<i32>>);
  impl ProcessExit for ChannelProcessExit {
    fn exit(&self, exit_code: i32) {
      let _sent = self.0.lock().unwrap().send(exit_code);
    }
  }
  let boundary: Arc<dyn ShardBoundary> =
    Arc::new(ExitRecordingBoundary::with_threads(Arc::new(ChannelProcessExit(Mutex::new(tx))), Arc::new(StdThreads)));
  let _run = run_timeout_exit_case("timeoutExit", 99, true, boundary);
  let code = rx.recv().expect("timeout waiter thread must invoke ProcessExit::exit");
  assert_eq!(code, 99);
}

#[cfg(feature = "blocking-api")]
#[test]
fn timeout_exit_waiter_skips_exit_when_a_hook_starts_during_the_wait() {
  type QueuedThread = (String, Box<dyn FnOnce() + Send>);
  #[derive(Default)]
  struct QueuedThreads(Mutex<Vec<QueuedThread>>);
  impl ThreadSpawner for QueuedThreads {
    fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
      self.0.lock().unwrap().push((String::from(name), task));
      Ok(())
    }
  }
  let _hook_guard = RunningJvmHookGuard::cleared();
  let exit_recorder = Arc::new(RecordingProcessExit::default());
  let threads = Arc::new(QueuedThreads::default());
  let boundary: Arc<dyn ShardBoundary> = Arc::new(ExitRecordingBoundary::with_threads(
    Arc::clone(&exit_recorder) as Arc<dyn ProcessExit>,
    Arc::clone(&threads) as Arc<dyn ThreadSpawner>,
  ));
  let _run = run_timeout_exit_case("hookTimeout", 55, true, boundary);
  let (names, workers): (Vec<_>, Vec<_>) = mem::take(&mut *threads.0.lock().unwrap()).into_iter().unzip();
  assert_eq!(names, ["CoordinatedShutdown-exit"], "the run started the waiter");
  assert!(exit_recorder.codes().is_empty(), "the run has not exited");
  RUNNING_JVM_HOOK.store(true, Ordering::SeqCst);
  workers.into_iter().for_each(|worker| worker());
  assert!(exit_recorder.codes().is_empty(), "the waiter re-checks the hook after the timeout");
}

#[cfg(feature = "blocking-api")]
#[test]
fn timeout_exit_waiter_does_not_exit_on_a_host_without_a_wait_clock() {
  let _lock = RUNNING_JVM_HOOK_TEST_LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let exit_recorder = Arc::new(RecordingProcessExit::default());
  let exit = ProcessExitContext {
    exit_code: 42,
    phase_timeout: Duration::ZERO,
    process_exit: Some(Arc::clone(&exit_recorder) as Arc<dyn ProcessExit>),
    threads: Some(Arc::new(InlineThreads)),
    exited: Arc::new(AtomicBool::new(false)),
  };
  exit.spawn_timeout_exit_waiter(&TerminationFuture::new(), None).expect("nothing is refused");
  assert!(exit_recorder.codes().is_empty(), "a limit the host cannot measure is not a phase timeout");
}

/// `CoordinatedShutdown.scala:248-265`: the thread that exits the process starts
/// before `finalTerminate()`, so the system goes on when it is refused.
#[cfg(feature = "blocking-api")]
#[test]
fn a_refused_timeout_exit_waiter_fails_the_task_that_ends_the_system() {
  struct NoThreadLeft;
  impl ThreadSpawner for NoThreadLeft {
    fn spawn(&self, _name: &str, _task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
      Err(NoThread::new("no thread is left".into()))
    }
  }
  let _hook_guard = RunningJvmHookGuard::cleared();
  for recovers in [false, true] {
    let exit_recorder = Arc::new(RecordingProcessExit::default());
    let boundary =
      ExitRecordingBoundary::with_threads(Arc::clone(&exit_recorder) as Arc<dyn ProcessExit>, Arc::new(NoThreadLeft));
    let (run, lines, system) = run_timeout_exit_case("refusedWaiter", 7, recovers, Arc::new(boundary));

    let failure = run.result().expect("the run ends at once").err();
    let warnings = lines.lock().unwrap().iter().filter(|(level, _)| *level == LogLevel::Warning).count();
    if recovers {
      assert!(failure.is_none(), "{failure:?}");
      let line = "Task [terminate-system] failed in phase [actor-system-terminate]: \
                  unable to start a thread: no thread is left";
      assert!(lines.lock().unwrap().contains(&(LogLevel::Warning, String::from(line))), "{:?}", lines.lock().unwrap());
    } else {
      assert!(failure.is_some_and(|error| error.is::<NoThread>()));
    }
    assert_eq!(warnings, usize::from(recovers));
    assert!(!system.when_terminated().is_completed(), "the system has ended");
    assert!(exit_recorder.codes().is_empty(), "the process has exited");
  }
}

#[cfg(feature = "blocking-api")]
#[test]
fn await_jvm_hook_run_waits_for_completion_and_bounds_timeout() {
  let scheduler = Arc::new(TestScheduler::default());
  let (shutdown, lines) = shutdown_with(settings(true, true, Duration::from_secs(1)), &scheduler);

  let completion = CoordinatedShutdownFuture::new(&SpinLockFactory);
  let finisher = completion.clone();
  let completed = Arc::new(AtomicBool::new(false));
  let completed_clone = Arc::clone(&completed);
  let sleep_for = dilated(Duration::from_millis(20));
  let thread = thread::spawn(move || {
    thread::sleep(sleep_for);
    completed_clone.store(true, Ordering::Release);
    finisher.complete(Ok(()));
  });

  shutdown.shared.await_jvm_hook_run(completion, dilated(Duration::from_secs(3)));
  assert!(completed.load(Ordering::Acquire), "await_jvm_hook_run must wait until future completes");
  thread.join().unwrap();
  assert!(
    !lines.lock().unwrap().iter().any(|(_, msg)| msg.contains("timed out")),
    "completed run must not log timeout warning"
  );

  let pending = CoordinatedShutdownFuture::new(&SpinLockFactory);
  let bound = dilated(Duration::from_millis(30));
  let started = Instant::now();
  shutdown.shared.await_jvm_hook_run(pending, bound);
  assert!(started.elapsed() >= bound, "uncompleted run must wait for the whole bound, waited {:?}", started.elapsed());
  assert!(
    lines.lock().unwrap().iter().any(
      |(level, msg)| *level == LogLevel::Warning && msg.contains("CoordinatedShutdown from JVM shutdown timed out")
    ),
    "uncompleted run must log timeout warning after bound"
  );
}

/// `Await.ready` only waits for the end, which may have failed (`CoordinatedShutdown.scala:255-258`).
#[cfg(feature = "blocking-api")]
#[test]
fn timeout_exit_waiter_does_not_exit_when_the_end_of_the_system_failed() {
  let _hook_guard = RunningJvmHookGuard::cleared();
  let exit_recorder = Arc::new(RecordingProcessExit::default());
  let exit = ProcessExitContext {
    exit_code: 42,
    phase_timeout: Duration::ZERO,
    process_exit: Some(Arc::clone(&exit_recorder) as Arc<dyn ProcessExit>),
    threads: Some(Arc::new(InlineThreads)),
    exited: Arc::new(AtomicBool::new(false)),
  };
  let when_terminated = TerminationFuture::new();
  when_terminated.fail(TerminationFailure::new(ActorError::message("handler")));
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "FailedEnd")));
  let root = next_actor_ref(root, Arc::new(FunctionBoundary::ignoring()));
  assert!(when_terminated.complete(Terminated::new(root, true, true)).is_empty());
  exit.spawn_timeout_exit_waiter(&when_terminated, Some(Duration::ZERO)).expect("nothing is refused");
  assert!(exit_recorder.codes().is_empty(), "a failed end is an end");

  exit.spawn_timeout_exit_waiter(&TerminationFuture::new(), Some(Duration::ZERO)).expect("nothing is refused");
  assert_eq!(exit_recorder.codes(), [42], "without an end the waiter exits");
}
