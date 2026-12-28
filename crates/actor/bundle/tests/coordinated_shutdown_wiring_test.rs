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

//! The coordinated shutdown's `actor-system-terminate` phase, which ends its
//! system (#1261; `CoordinatedShutdown.scala:238-276`, `:745-747`).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::future::ready;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  ClusterDowningReason, CoordinatedShutdownId, Reason, ShutdownPhaseConfig, ShutdownReasonOverride, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, ProcessExit, Runnable};

use core::error;
use core::future;
use core::pin;
use core::task;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::any::TypeId;
use std::num;
use std::sync::mpsc;
use std::sync::Mutex;
use std::thread;
use std::time::Instant;
fn new_system(config: CoordinatedShutdownConfig) -> ActorSystem {
  let settings = CoordinatedShutdownSettings::try_from(config).expect("the config is valid");
  ActorSystem::with_setup(
    "coordinatedShutdownWiring",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  )
}

// The end of the system closes the scheduler, which runs the phase's timeout
// before it is due; the original treats it as too early and waits for the
// end, so a phase that does not recover still succeeds.
#[test]
fn the_end_of_the_system_does_not_time_out_a_phase_that_does_not_recover() {
  let mut config = CoordinatedShutdownConfig::default();
  config.phases.insert(
    "actor-system-terminate".to_owned(),
    ShutdownPhaseConfig {
      depends_on: ["before-actor-system-terminate".to_owned()].into(),
      timeout: Some(Duration::from_secs(10)),
      recover: Some(false),
      enabled: Some(true),
    },
  );
  let mut system = new_system(config);

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let result = co.run_from(coordinated_shutdown::UnknownReason, None);
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
}

// The system ends after every task of `actor-system-terminate` has started,
// as the original's tasks of one phase run beside the end it starts.
#[test]
fn a_task_of_the_last_phase_starts_before_the_system_ends() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let ended = system.when_terminated();
  let ended_at_start = Arc::new(AtomicBool::new(true));
  co.add_task("actor-system-terminate", "user-task", {
    let ended_at_start = Arc::clone(&ended_at_start);
    move || {
      ended_at_start.store(ended.is_completed(), Ordering::SeqCst);
      ready(Ok(()))
    }
  })
  .unwrap();

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  assert!(!ended_at_start.load(Ordering::SeqCst), "the task started while the system ran");
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// The end of the system stops the actors of `/user` before those of
// `/system`, so a task of `actor-system-terminate` that waits for a user actor
// sees it end, as the original's watcher under `/system` does.
#[test]
fn a_task_of_the_last_phase_sees_a_user_actor_end_with_the_system() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = system.actor_of(Props::new(|| Idle));
  system.run_until_idle();
  co.add_actor_termination_task("actor-system-terminate", "user-actor", &actor, None).unwrap();

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  let result = co.run_from(coordinated_shutdown::UnknownReason, None);
  assert!(matches!(result.result(), Some(Ok(()))), "the run ends when the actor has ended: {result:?}");
}

// The end of the system stops the actors of `/system` together, the one a
// task of `actor-system-terminate` waits for among them; the task still sees
// it end, so the run ends with the system.
#[test]
fn a_task_of_the_last_phase_sees_a_system_actor_end_with_the_system() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = system.downgrade().system_actor_of(Props::new(|| Idle), "service").unwrap();
  system.run_until_idle();
  co.add_actor_termination_task("actor-system-terminate", "system-actor", &actor, None).unwrap();

  system.terminate();
  system.run_until_idle();

  assert!(system.when_terminated().is_completed());
  let result = co.run_from(coordinated_shutdown::UnknownReason, None);
  assert!(matches!(result.result(), Some(Ok(()))), "the run ends when the actor has ended: {result:?}");
}

// A task may wait for an actor of another system; the run waits until that
// actor has ended, as the original's watcher watches it, and does not take an
// actor this system does not know for one that has ended.
#[test]
fn a_task_waits_for_an_actor_of_another_system_until_it_ends() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let mut other = new_system(CoordinatedShutdownConfig::default());
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = other.actor_of(Props::new(|| Idle));
  other.run_until_idle();
  co.add_actor_termination_task("before-actor-system-terminate", "other-actor", &actor, None).unwrap();

  let result = co.run(coordinated_shutdown::UnknownReason);
  system.run_until_idle();
  other.run_until_idle();
  system.run_until_idle();
  assert!(!result.is_completed(), "the run waits for the live actor of the other system");

  other.stop(&actor);
  for _ in 0..4 {
    other.run_until_idle();
    system.run_until_idle();
  }
  assert!(matches!(result.result(), Some(Ok(()))), "the run ends when the actor has ended: {result:?}");
  assert!(system.when_terminated().is_completed());
}

// #1229: Calling a CoordinatedShutdown task's Waker while holding a lock that
// the task's Future::poll also acquires must not deadlock (Pekko runs task
// continuations on internalDispatcher, CoordinatedShutdown.scala:717).
#[test]
fn coordinated_shutdown_waker_does_not_deadlock_when_woken_under_future_lock() {
  struct LockHeldWakeFuture {
    state: Arc<Mutex<(bool, Option<task::Waker>)>>,
  }

  impl future::Future for LockHeldWakeFuture {
    type Output = Result<(), Box<dyn error::Error + Send + Sync>>;

    fn poll(self: pin::Pin<&mut Self>, cx: &mut task::Context<'_>) -> task::Poll<Self::Output> {
      let mut guard = self.state.lock().unwrap();
      if guard.0 {
        task::Poll::Ready(Ok(()))
      } else {
        guard.1 = Some(cx.waker().clone());
        task::Poll::Pending
      }
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let mut system = new_system(CoordinatedShutdownConfig::default());
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
    let state = Arc::new(Mutex::new((false, None)));
    let task_state = Arc::clone(&state);
    co.add_task("service-stop", "lock-held-wake", move || {
      Box::pin(LockHeldWakeFuture { state: Arc::clone(&task_state) })
    })
    .unwrap();

    let result = co.run(UnknownReason);
    system.run_until_idle();
    assert!(!result.is_completed(), "task must still be pending before wake");

    let (tx, rx) = mpsc::channel();
    let notifier_state = Arc::clone(&state);
    thread::spawn(move || {
      // Intentionally hold the mutex across wake(), which deadlocks if wake()
      // synchronously polls the future on the notifying thread.
      let mut guard = notifier_state.lock().unwrap();
      guard.0 = true;
      let waker = guard.1.take().expect("first poll registered a waker");
      waker.wake();
      drop(guard);
      let _ = tx.send(());
    });

    rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .expect("waking a CoordinatedShutdown task under its own lock timed out (deadlocked on waking thread)");
    system.run_until_idle();
    assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("waking a CoordinatedShutdown task under its own lock timed out (deadlocked)");
  worker.join().expect("worker thread panicked");
}

// #1229: On a pooled system, waking a CoordinatedShutdown task while holding
// its future's mutex dispatches the continuation to a dispatcher pool thread
// without deadlocking.
#[test]
fn coordinated_shutdown_waker_runs_continuation_on_pool_thread_without_deadlocking_under_lock() {
  #[derive(Default)]
  struct PoolWakeState {
    ready: bool,
    waker: Option<task::Waker>,
    polled_on: Option<thread::ThreadId>,
  }

  struct PoolLockHeldWakeFuture {
    state: Arc<Mutex<PoolWakeState>>,
    ready_tx: Option<mpsc::Sender<()>>,
  }

  impl future::Future for PoolLockHeldWakeFuture {
    type Output = Result<(), Box<dyn error::Error + Send + Sync>>;

    fn poll(mut self: pin::Pin<&mut Self>, cx: &mut task::Context<'_>) -> task::Poll<Self::Output> {
      let mut guard = self.state.lock().unwrap();
      if guard.ready {
        guard.polled_on = Some(thread::current().id());
        task::Poll::Ready(Ok(()))
      } else {
        guard.waker = Some(cx.waker().clone());
        drop(guard);
        if let Some(tx) = self.ready_tx.take() {
          let _ = tx.send(());
        }
        task::Poll::Pending
      }
    }
  }

  struct ActiveDrop(Arc<AtomicUsize>);

  impl Drop for ActiveDrop {
    fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::AcqRel);
    }
  }

  struct CountingExecutor {
    active_tasks: Arc<AtomicUsize>,
    inner: Box<dyn DispatcherExecutor>,
  }

  impl DispatcherExecutor for CountingExecutor {
    fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
      self.active_tasks.fetch_add(1, Ordering::AcqRel);
      let active = Arc::clone(&self.active_tasks);
      self.inner.execute(Runnable::new(move || {
        let _guard = ActiveDrop(active);
        task.run();
      }))
    }

    fn shutdown(&self) {
      self.inner.shutdown();
    }
  }

  struct CountingExecutorFactory {
    active_tasks: Arc<AtomicUsize>,
    inner: ThreadPoolExecutorFactory,
  }

  impl DispatcherExecutorFactory for CountingExecutorFactory {
    fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(CountingExecutor { active_tasks: Arc::clone(&self.active_tasks), inner: self.inner.create(name) })
    }

    fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      self.create(name)
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let active_tasks = Arc::new(AtomicUsize::new(0));
    let pool = Arc::new(CountingExecutorFactory {
      active_tasks: Arc::clone(&active_tasks),
      inner: ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(2).unwrap()),
    });
    let dispatchers = Dispatchers::with_defaults().with_executor(INTERNAL_DISPATCHER_ID, pool, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("CoordinatedShutdownPool", Arc::new(ChannelBoundary::new()), setup);
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");

    let state = Arc::new(Mutex::new(PoolWakeState::default()));
    let (polled_tx, polled_rx) = mpsc::channel();
    let task_state = Arc::clone(&state);
    co.add_task("service-stop", "pool-lock-held-wake", move || {
      Box::pin(PoolLockHeldWakeFuture { state: Arc::clone(&task_state), ready_tx: Some(polled_tx) })
    })
    .unwrap();

    let result = co.run(UnknownReason);
    polled_rx
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("first poll ran on the pool");
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    // Wait for the initial pool drive to finish so `wake()` must schedule a
    // fresh drive rather than appending to an in-flight drive.
    while active_tasks.load(Ordering::Acquire) > 0 {
      assert!(std::time::Instant::now() < deadline, "initial pool drive did not finish");
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(2)));
    }
    assert!(!result.is_completed(), "task must still be pending before wake");

    let (tx, rx) = mpsc::channel();
    let notifier_state = Arc::clone(&state);
    thread::spawn(move || {
      let notifier_thread = thread::current().id();
      let mut guard = notifier_state.lock().unwrap();
      guard.ready = true;
      let waker = guard.waker.take().expect("first poll registered a waker");
      waker.wake();
      drop(guard);
      let _ = tx.send(notifier_thread);
    });

    let notifier_thread = rx
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("waking a CoordinatedShutdown task under its own lock timed out");

    let polled_thread = loop {
      if let Some(id) = state.lock().unwrap().polled_on {
        break id;
      }
      assert!(std::time::Instant::now() < deadline, "pooled CoordinatedShutdown did not poll continuation after wake");
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
    };
    assert_ne!(polled_thread, notifier_thread, "continuation ran off the notifying thread");
    while !result.is_completed() || !system.when_terminated().is_completed() {
      assert!(std::time::Instant::now() < deadline, "pooled CoordinatedShutdown did not finish after wake");
      system.run_until_idle();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
    assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("pooled CoordinatedShutdown wake under lock timed out (deadlocked)");
  worker.join().expect("worker thread panicked");
}

// #1229: Even when `BootstrapSetup::with_default_execution_context` installs
// an `InlineTaskExecutor` as the default dispatcher's executor, waking a
// `CoordinatedShutdown` task while holding its future's mutex must not poll
// inline on the notifying thread or deadlock.
#[test]
fn coordinated_shutdown_waker_does_not_deadlock_with_inline_bootstrap_execution_context() {
  struct LockHeldWakeFuture {
    state: Arc<Mutex<(bool, Option<task::Waker>)>>,
  }

  impl future::Future for LockHeldWakeFuture {
    type Output = Result<(), Box<dyn error::Error + Send + Sync>>;

    fn poll(self: pin::Pin<&mut Self>, cx: &mut task::Context<'_>) -> task::Poll<Self::Output> {
      let mut guard = self.state.lock().unwrap();
      if guard.0 {
        task::Poll::Ready(Ok(()))
      } else {
        guard.1 = Some(cx.waker().clone());
        task::Poll::Pending
      }
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let mut dispatch_settings = DispatchSettings::new();
    dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor::new())))
      .with_setup(dispatch_settings);
    let mut system =
      ActorSystem::with_setup("CoordinatedShutdownInlineBootstrap", Arc::new(ChannelBoundary::new()), setup);
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");

    let state = Arc::new(Mutex::new((false, None)));
    let task_state = Arc::clone(&state);
    co.add_task("service-stop", "inline-bootstrap-lock-held-wake", move || {
      Box::pin(LockHeldWakeFuture { state: Arc::clone(&task_state) })
    })
    .unwrap();

    let result = co.run(UnknownReason);
    system.run_until_idle();
    assert!(!result.is_completed(), "task must still be pending before wake");

    let (tx, rx) = mpsc::channel();
    let notifier_state = Arc::clone(&state);
    thread::spawn(move || {
      let mut guard = notifier_state.lock().unwrap();
      guard.0 = true;
      let waker = guard.1.take().expect("first poll registered a waker");
      waker.wake();
      drop(guard);
      let _ = tx.send(());
    });

    rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .expect("waking under future lock timed out with inline BootstrapSetup execution context");
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    while !result.is_completed() || !system.when_terminated().is_completed() {
      assert!(Instant::now() < deadline, "CoordinatedShutdown did not finish after wake");
      system.run_until_idle();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
    assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("waking under future lock timed out with inline BootstrapSetup execution context");
  worker.join().expect("worker thread panicked");
}

// #1229: A shutdown task calling `ActorSystem::terminate()` on the same system
// must not spin waiting for its own active `InternalTaskExecutor::drain` frame.
#[test]
fn coordinated_shutdown_task_calling_terminate_does_not_spin_on_itself() {
  let mut system = new_system(CoordinatedShutdownConfig::default());
  let weak = system.downgrade();
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let slot: Arc<Mutex<Option<ActorSystem>>> = Arc::new(Mutex::new(Some(system)));
  let called_terminate = Arc::new(AtomicBool::new(false));
  let task_slot = Arc::clone(&slot);
  let task_called = Arc::clone(&called_terminate);
  let (tx, rx) = mpsc::channel();
  co.add_task("service-stop", "reentrant-terminate", move || {
    let sys = task_slot.lock().unwrap().take().expect("system is available inside shutdown task");
    drop(sys.terminate());
    task_called.store(true, Ordering::SeqCst);
    *task_slot.lock().unwrap() = Some(sys);
    let _ = tx.send(());
    ready(Ok(()))
  })
  .unwrap();

  let result = co.run(UnknownReason);
  let handle = thread::spawn(move || {
    weak.run_until_idle();
  });

  rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2)))
    .expect("calling ActorSystem::terminate() from inside a shutdown task spun on itself");
  handle.join().expect("drive thread returned");
  assert!(called_terminate.load(Ordering::SeqCst), "shutdown task called terminate()");
  let system = slot.lock().unwrap().take().expect("system returned to slot");
  assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
  assert!(system.when_terminated().is_completed());
}

/// Threads for the internal dispatcher that can keep back the runs of the
/// guardians, from [`keep_back`](Self::keep_back) to
/// [`let_through`](Self::let_through).
#[derive(Clone)]
struct LateGuardians {
  threads: ThreadPoolExecutorFactory,
  runs: Arc<Mutex<InternalRuns>>,
}

#[derive(Default)]
struct InternalRuns {
  /// Runs that the threads have taken and not finished.
  busy: usize,
  kept: Option<Vec<Runnable>>,
}

/// Counts one run in [`InternalRuns::busy`] until it is dropped: after the run,
/// or without one when the threads refuse or discard it.
struct BusyRun(Arc<Mutex<InternalRuns>>);

impl Drop for BusyRun {
  fn drop(&mut self) {
    self.0.lock().unwrap().busy -= 1;
  }
}

impl LateGuardians {
  fn new(threads: usize) -> Self {
    let threads = ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(threads).unwrap());
    Self { threads, runs: Arc::default() }
  }

  /// Waits until the threads rest, and keeps back every later run. A guardian at
  /// rest needs a new run for its next message, so none escapes.
  fn keep_back(&self) {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    loop {
      let mut runs = self.runs.lock().unwrap();
      if runs.busy == 0 {
        runs.kept = Some(Vec::new());
        return;
      }
      drop(runs);
      assert!(Instant::now() < deadline, "the internal dispatcher did not come to rest");
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
  }

  /// Gives later runs to the threads, and returns the runs kept back.
  fn let_through(&self) -> Vec<Runnable> {
    let kept = self.runs.lock().unwrap().kept.take().expect("runs are kept back");
    assert!(!kept.is_empty(), "the guardian's run was kept back");
    kept
  }
}

impl DispatcherExecutorFactory for LateGuardians {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(LateGuardiansExecutor { threads: self.threads.create(name), runs: Arc::clone(&self.runs) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct LateGuardiansExecutor {
  threads: Box<dyn DispatcherExecutor>,
  runs: Arc<Mutex<InternalRuns>>,
}

impl DispatcherExecutor for LateGuardiansExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    {
      let mut runs = self.runs.lock().unwrap();
      if let Some(kept) = runs.kept.as_mut() {
        kept.push(task);
        return Ok(());
      }
      runs.busy += 1;
    }
    let busy = BusyRun(Arc::clone(&self.runs));
    let slot = Arc::new(Mutex::new(Some(task)));
    let taken_from = Arc::clone(&slot);
    let counted = Runnable::new(move || {
      let _busy = busy;
      let task = taken_from.lock().unwrap().take().expect("a run is taken once");
      task.run();
    });
    // The caller may hand a refused task over again, so it gets its own task
    // back and not the one that counts. Without a thread the pool keeps the run,
    // which still counts.
    self.threads.execute(counted).map_err(|failure| match failure {
      | ExecutionFailure::Rejected(rejected) => {
        let task = slot.lock().unwrap().take().expect("a refused run has not started");
        rejected.with_task(task).into()
      },
      | ExecutionFailure::NoThread(_) => failure,
    })
  }

  fn shutdown(&self) {
    self.threads.shutdown();
  }
}

/// Hands `task` to a pool that is shut down, and returns it from the refusal.
fn refused_by(executor: &dyn DispatcherExecutor, task: Runnable) -> Runnable {
  match executor.execute(task) {
    | Err(ExecutionFailure::Rejected(rejected)) => rejected.into_task(),
    | other => panic!("the threads are shut down, but the pool answered {other:?}"),
  }
}

// #3260: A dispatcher hands a refused run over again, so a refusal must return
// the run itself and leave nothing counted as busy.
#[test]
fn late_guardians_return_a_refused_run_uncounted() {
  let guardians = LateGuardians::new(1);
  let executor = guardians.create("refusing");
  executor.shutdown();
  let ran = Arc::new(AtomicUsize::new(0));
  let task_ran = Arc::clone(&ran);
  let task = Runnable::new(move || {
    task_ran.fetch_add(1, Ordering::SeqCst);
  });
  let address = task.data();

  let task = refused_by(&*executor, task);
  assert_eq!(guardians.runs.lock().unwrap().busy, 0, "a refused run is not busy");
  let task = refused_by(&*executor, task);
  assert_eq!(guardians.runs.lock().unwrap().busy, 0, "a run refused twice is not busy");

  assert_eq!(task.data(), address, "the refusal returns the run that was handed over");
  task.run();
  assert_eq!(ran.load(Ordering::SeqCst), 1);
  assert_eq!(guardians.runs.lock().unwrap().busy, 0, "a run outside the threads is not counted");
}

/// Drives the system until `is_done`. One drive is not enough where the
/// guardians have threads and the user actors have none: a guardian can start an
/// actor after the drive has returned, and only a later drive runs it (#3260).
fn drive_until(system: &WeakActorSystem, what: &str, is_done: impl Fn() -> bool) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while !is_done() {
    assert!(Instant::now() < deadline, "{what}");
    system.run_until_idle();
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
  }
}

// #1229 / #1224: An actor calling `ActorSystem::terminate()` inside `receive`
// must not deadlock with an active shutdown task on a thread of the internal
// dispatcher that calls back into the system. The default dispatcher has no
// threads here, so the actor runs in the drives of this test. The guardian
// starts it only after the first drive, which once happened by chance (#3260).
#[test]
fn coordinated_shutdown_terminate_in_receive_does_not_deadlock_with_active_pool_task() {
  struct TerminateInReceiveActor {
    slot: Arc<Mutex<Option<ActorSystem>>>,
    proceed_tx: Option<mpsc::Sender<()>>,
    task_stopped_rx: Option<mpsc::Receiver<()>>,
    done_tx: Option<mpsc::Sender<()>>,
  }

  impl Actor for TerminateInReceiveActor {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      if let Some(tx) = self.proceed_tx.take() {
        let _ = tx.send(());
      }
      if let Some(rx) = self.task_stopped_rx.take() {
        rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
          .expect("shutdown task ran stop on pool concurrently");
      }
      let sys = self.slot.lock().unwrap().take().expect("system is available inside receive");
      drop(sys.terminate());
      *self.slot.lock().unwrap() = Some(sys);
      if let Some(tx) = self.done_tx.take() {
        let _ = tx.send(());
      };
      Ok(())
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let guardians = LateGuardians::new(2);
    let internal = Arc::new(guardians.clone());
    let dispatchers = Dispatchers::with_defaults().with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let mut system =
      ActorSystem::with_setup("CoordinatedShutdownPermitDeadlock", Arc::new(ChannelBoundary::new()), setup);
    let weak = system.downgrade();
    let when_terminated = system.when_terminated();
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
    let target = system.actor_of(Props::new(|| Idle));

    let (task_started_tx, task_started_rx) = mpsc::channel();
    let (task_stopped_tx, task_stopped_rx) = mpsc::channel();
    let (proceed_tx, proceed_rx) = mpsc::channel();
    let (receive_done_tx, receive_done_rx) = mpsc::channel();
    let slot: Arc<Mutex<Option<ActorSystem>>> = Arc::new(Mutex::new(None));

    let actor_slot = Arc::clone(&slot);
    let actor_proceed = Mutex::new(Some(proceed_tx));
    let actor_stopped_rx = Mutex::new(Some(task_stopped_rx));
    let actor_done = Mutex::new(Some(receive_done_tx));
    guardians.keep_back();
    let caller = system.actor_of(Props::new(move || TerminateInReceiveActor {
      slot: Arc::clone(&actor_slot),
      proceed_tx: actor_proceed.lock().unwrap().take(),
      task_stopped_rx: actor_stopped_rx.lock().unwrap().take(),
      done_tx: actor_done.lock().unwrap().take(),
    }));
    system.run_until_idle();

    let task_weak = weak.clone();
    let task_target = target;
    let proceed_rx = Mutex::new(proceed_rx);
    co.add_task("service-stop", "stop-target-concurrently", move || {
      let _ = task_started_tx.send(());
      let _ = proceed_rx.lock().unwrap().recv();
      task_weak.stop(&task_target);
      let _ = task_stopped_tx.send(());
      ready(Ok(()))
    })
    .unwrap();

    *slot.lock().unwrap() = Some(system);

    let late_start = guardians.let_through();
    let result = co.run(UnknownReason);
    task_started_rx
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("shutdown task started on pool");

    caller.tell("trigger-terminate", caller.clone());
    weak.run_until_idle();
    late_start.into_iter().for_each(Runnable::run);

    drive_until(&weak, "receive did not return from terminate()", || receive_done_rx.try_recv().is_ok());
    drive_until(&weak, "CoordinatedShutdown did not finish after receive returned", || {
      result.is_completed() && when_terminated.is_completed()
    });
    let system = slot.lock().unwrap().take().expect("system returned to slot");
    assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("terminate() while holding permit deadlocked with active pool task");
  worker.join().expect("worker thread panicked");
}

// #1229: Calling `ActorSystem::terminate()` while another worker thread is
// already executing a shutdown task that waits for a signal from the caller
// after `terminate()` returns must return `TerminationFuture` without spinning.
#[test]
fn coordinated_shutdown_terminate_does_not_block_on_already_running_pool_task() {
  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let pool = Arc::new(ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(2).unwrap()));
    let dispatchers = Dispatchers::with_defaults().with_executor(INTERNAL_DISPATCHER_ID, pool, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let mut system =
      ActorSystem::with_setup("CoordinatedShutdownNonBlockingTerminate", Arc::new(ChannelBoundary::new()), setup);
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");

    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    co.add_task("service-stop", "waits-for-post-terminate-signal", move || {
      let _ = started_tx.send(());
      let _ = release_rx.lock().unwrap().recv();
      ready(Ok(()))
    })
    .unwrap();

    let result = co.run(UnknownReason);
    started_rx
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("shutdown task started on pool");

    let terminated = system.terminate();
    assert!(!terminated.is_completed(), "shutdown task is still waiting for signal");

    let _ = release_tx.send(());

    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    while !result.is_completed() || !terminated.is_completed() {
      assert!(std::time::Instant::now() < deadline, "CoordinatedShutdown did not finish after release");
      system.run_until_idle();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
    assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
    assert!(terminated.is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("ActorSystem::terminate() blocked on already-running pool task");
  worker.join().expect("worker thread panicked");
}

// #1229: With `BootstrapSetup::with_default_execution_context(InlineTaskExecutor)`,
// holding a Future's mutex while calling `actor.tell(...)` whose actor wakes
// that Future must not run the continuation inline before `tell()` returns.
#[test]
fn coordinated_shutdown_nested_tell_wake_does_not_deadlock_with_inline_bootstrap_execution_context() {
  struct LockHeldWakeFuture {
    state: Arc<Mutex<(bool, Option<task::Waker>)>>,
  }

  impl future::Future for LockHeldWakeFuture {
    type Output = Result<(), Box<dyn error::Error + Send + Sync>>;

    fn poll(self: pin::Pin<&mut Self>, cx: &mut task::Context<'_>) -> task::Poll<Self::Output> {
      let mut guard = self.state.lock().unwrap();
      if guard.0 {
        task::Poll::Ready(Ok(()))
      } else {
        guard.1 = Some(cx.waker().clone());
        task::Poll::Pending
      }
    }
  }

  struct WakingActor {
    waker_slot: Arc<Mutex<Option<task::Waker>>>,
  }

  impl Actor for WakingActor {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      if let Some(waker) = self.waker_slot.lock().unwrap().take() {
        waker.wake();
      };
      Ok(())
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let mut dispatch_settings = DispatchSettings::new();
    dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor::new())))
      .with_setup(dispatch_settings);
    let mut system =
      ActorSystem::with_setup("CoordinatedShutdownNestedInlineTell", Arc::new(ChannelBoundary::new()), setup);
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");

    let state = Arc::new(Mutex::new((false, None)));
    let task_state = Arc::clone(&state);
    co.add_task("service-stop", "nested-tell-wake", move || {
      Box::pin(LockHeldWakeFuture { state: Arc::clone(&task_state) })
    })
    .unwrap();

    let waker_slot = Arc::new(Mutex::new(None));
    let actor_slot = Arc::clone(&waker_slot);
    let actor = system.actor_of(Props::new(move || WakingActor { waker_slot: Arc::clone(&actor_slot) }));
    system.run_until_idle();

    let result = co.run(UnknownReason);
    system.run_until_idle();
    assert!(!result.is_completed(), "task must still be pending before wake");

    {
      let mut guard = state.lock().unwrap();
      guard.0 = true;
      *waker_slot.lock().unwrap() = guard.1.take();
      // Hold `state` mutex across `tell()`; the actor wakes the future inside
      // `receive` on the same thread via `ExecutionContextExecutor`.
      actor.tell("wake", actor.clone());
    }

    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    while !result.is_completed() || !system.when_terminated().is_completed() {
      assert!(Instant::now() < deadline, "CoordinatedShutdown did not finish after nested tell wake");
      system.run_until_idle();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
    assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("nested tell -> wake under future lock deadlocked with inline BootstrapSetup execution context");
  worker.join().expect("worker thread panicked");
}

// #1229: If the default dispatcher executor panics inside `execute` when
// scheduling an internal continuation, `InternalTaskExecutor` must keep the
// queued task accepted for manual driving instead of unwinding and letting
// `CoordinatedShutdown` schedule a duplicate concurrent driver.
#[test]
fn coordinated_shutdown_panicking_default_executor_falls_back_to_manual_drive() {
  struct ActiveDrop(Arc<AtomicUsize>);

  impl Drop for ActiveDrop {
    fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::AcqRel);
    }
  }

  struct PanickingExecutor {
    panic_on_execute: Arc<AtomicBool>,
    panicked: Arc<AtomicBool>,
    active_tasks: Arc<AtomicUsize>,
    inner: Box<dyn DispatcherExecutor>,
  }

  impl DispatcherExecutor for PanickingExecutor {
    fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
      if self.panic_on_execute.load(Ordering::Acquire) {
        self.panicked.store(true, Ordering::Release);
        panic!("simulated default executor panic");
      }
      self.active_tasks.fetch_add(1, Ordering::AcqRel);
      let active = Arc::clone(&self.active_tasks);
      self.inner.execute(Runnable::new(move || {
        let _guard = ActiveDrop(active);
        task.run();
      }))
    }

    fn shutdown(&self) {
      self.inner.shutdown();
    }
  }

  struct PanickingExecutorFactory {
    panic_on_execute: Arc<AtomicBool>,
    panicked: Arc<AtomicBool>,
    active_tasks: Arc<AtomicUsize>,
    inner: ThreadPoolExecutorFactory,
  }

  impl DispatcherExecutorFactory for PanickingExecutorFactory {
    fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(PanickingExecutor {
        panic_on_execute: Arc::clone(&self.panic_on_execute),
        panicked: Arc::clone(&self.panicked),
        active_tasks: Arc::clone(&self.active_tasks),
        inner: self.inner.create(name),
      })
    }

    fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
      self.create(name)
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let panic_on_execute = Arc::new(AtomicBool::new(false));
    let panicked = Arc::new(AtomicBool::new(false));
    let active_tasks = Arc::new(AtomicUsize::new(0));
    let factory = Arc::new(PanickingExecutorFactory {
      panic_on_execute: Arc::clone(&panic_on_execute),
      panicked: Arc::clone(&panicked),
      active_tasks: Arc::clone(&active_tasks),
      inner: ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(1).unwrap()),
    });
    let mut dispatch = DispatchSettings::new();
    dispatch.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatch)
      .with_setup(dispatchers);
    let mut system =
      ActorSystem::with_setup("CoordinatedShutdownPanickingExecutor", Arc::new(ChannelBoundary::new()), setup);
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");

    let state = Arc::new(Mutex::new((false, None::<task::Waker>)));
    let task_state = Arc::clone(&state);
    co.add_task("service-stop", "panic-fallback", move || {
      let state = Arc::clone(&task_state);
      Box::pin(future::poll_fn(move |cx| {
        let mut guard = state.lock().unwrap();
        if guard.0 {
          task::Poll::Ready(Ok(()))
        } else {
          guard.1 = Some(cx.waker().clone());
          task::Poll::Pending
        }
      }))
    })
    .unwrap();

    let result = co.run(UnknownReason);
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    let waker = loop {
      {
        let mut guard = state.lock().unwrap();
        if let Some(waker) = guard.1.take() {
          guard.0 = true;
          break waker;
        }
      }
      assert!(std::time::Instant::now() < deadline, "first poll did not register a waker");
      system.run_until_idle();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    };
    // Wait for the initial pool drive to return so `wake()` must schedule a
    // new drive through `PanickingExecutor::execute`.
    while active_tasks.load(Ordering::Acquire) > 0 {
      assert!(std::time::Instant::now() < deadline, "initial pool drive did not finish");
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(2)));
    }
    assert!(!result.is_completed(), "task must be pending before wake");

    // Arm the panic only for the wake's `execute_internal` dispatch; must not
    // unwind out of `wake()` and must fall back to manual driving.
    panic_on_execute.store(true, Ordering::Release);
    waker.wake();
    panic_on_execute.store(false, Ordering::Release);
    assert!(panicked.load(Ordering::Acquire), "wake() must have reached the panicking executor branch");

    while !result.is_completed() || !system.when_terminated().is_completed() {
      assert!(std::time::Instant::now() < deadline, "CoordinatedShutdown did not finish after manual fallback");
      system.run_until_idle();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
    assert!(matches!(result.result(), Some(Ok(()))), "the run succeeds: {result:?}");
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("panicking default executor prevented manual fallback");
  worker.join().expect("worker thread panicked");
}

// #1229: A second `ActorSystem::terminate()` call after shutdown has already
// started must return the existing `TerminationFuture` without polling queued
// continuations inline on the calling thread.
#[test]
fn coordinated_shutdown_second_terminate_under_future_lock_does_not_poll_or_deadlock() {
  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let mut system = new_system(CoordinatedShutdownConfig::default());
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
    let state = Arc::new(Mutex::new((false, None::<task::Waker>)));
    let task_state = Arc::clone(&state);
    co.add_task("service-stop", "second-terminate-lock", move || {
      let state = Arc::clone(&task_state);
      Box::pin(future::poll_fn(move |cx| {
        let mut guard = state.lock().unwrap();
        if guard.0 {
          task::Poll::Ready(Ok(()))
        } else {
          guard.1 = Some(cx.waker().clone());
          task::Poll::Pending
        }
      }))
    })
    .unwrap();

    let first = system.terminate();
    assert!(!first.is_completed(), "task must still be pending after first terminate");

    {
      let mut guard = state.lock().unwrap();
      guard.0 = true;
      let waker = guard.1.take().expect("first poll registered a waker");
      waker.wake();
      // Holding the future's mutex across a second `terminate()` must not poll
      // the queued continuation inline.
      let second = system.terminate();
      assert!(!second.is_completed(), "second terminate must not poll under caller's mutex");
    }

    system.run_until_idle();
    assert!(first.is_completed());
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("second terminate() under future lock deadlocked");
  worker.join().expect("worker thread panicked");
}

// #1229, #2778: Dropping `ActorSystem` while holding an application mutex that
// an in-flight pooled shutdown task is waiting to acquire must not deadlock or
// spin past `close-actor-system-timeout`, and releasing the mutex lets
// background threads finish termination.
#[test]
fn coordinated_shutdown_drop_under_future_lock_does_not_wait_for_active_pool_task() {
  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let pool = Arc::new(ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(2).unwrap()));
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
    let limit = TestTimeFactor::from_env().dilated(Duration::from_millis(80));
    let shutdown = CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(limit);
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(shutdown)
      .with_setup(dispatchers);
    let mut system =
      ActorSystem::with_setup("CoordinatedShutdownDropUnderLock", Arc::new(ChannelBoundary::new()), setup);
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
    let end = system.when_terminated();

    let app_lock = Arc::new(Mutex::new(()));
    let (started_tx, started_rx) = mpsc::channel();
    let task_lock = Arc::clone(&app_lock);
    co.add_task("service-stop", "waits-on-app-lock", move || {
      let _ = started_tx.send(());
      let _guard = task_lock.lock().unwrap();
      ready(Ok(()))
    })
    .unwrap();

    let held = app_lock.lock().unwrap();
    let _run = co.run(UnknownReason);
    started_rx
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("shutdown task started on pool");
    // Drop `system` while still holding `app_lock`; must return once
    // `close-actor-system-timeout` elapses rather than deadlocking on `app_lock`.
    drop(system);
    drop(held);
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    while !end.is_completed() {
      assert!(Instant::now() < deadline, "background threads did not finish termination after releasing app_lock");
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("ActorSystem::drop() spun waiting for pooled shutdown task blocked on caller's mutex");
  worker.join().expect("worker thread panicked");
}

// #2778: When a pooled `ActorSystem::drop` times out while a coordinated
// shutdown task in a phase before `actor-system-terminate` is still running
// and the caller has dropped its handle to `CoordinatedShutdown`, the
// keep-alive must retain the extension registry until background shutdown
// completes `when_terminated` and then release both the registry and executor.
#[test]
fn coordinated_shutdown_drop_timeout_retains_extensions_until_background_termination_completes() {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let limit = TestTimeFactor::from_env().dilated(Duration::from_millis(80));
  let shutdown = CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(limit);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(shutdown)
    .with_setup(dispatchers);
  let boundary = Arc::new(ChannelBoundary::new());
  let boundary_weak = Arc::downgrade(&boundary);
  let mut system = ActorSystem::with_setup("CoordinatedShutdownDropKeepAlive", boundary, setup);
  let end = system.when_terminated();

  let (started_tx, started_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let release_rx = Arc::new(Mutex::new(release_rx));
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let co_weak = Arc::downgrade(&co);
  co.add_task("service-stop", "outlasts-close-timeout", move || {
    let _ = started_tx.send(());
    let _ = release_rx.lock().unwrap().recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
    ready(Ok(()))
  })
  .unwrap();
  // Drop the caller's handle to `CoordinatedShutdown` before dropping `system`.
  drop(co);

  // Drop `system`; `terminate()` starts `CoordinatedShutdown`, the task blocks
  // past `close-actor-system-timeout`, and `drop(system)` returns while keeping
  // the extension registry and executor alive for background completion.
  drop(system);
  started_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("coordinated shutdown task started on pool");
  assert!(!end.is_completed(), "system is still terminating while service-stop task is blocked");
  assert!(co_weak.upgrade().is_some(), "extension registry must stay alive while background shutdown runs");

  // Releasing the task lets background shutdown reach `actor-system-terminate`,
  // complete `when_terminated`, and drop the keep-alive without leaking.
  let _ = release_tx.send(());
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while !end.is_completed() {
    assert!(Instant::now() < deadline, "background coordinated shutdown did not complete when_terminated");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
  }
  // Drop `end` so `Terminated`'s `ActorRef` no longer retains `boundary`.
  drop(end);
  let release_deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while co_weak.upgrade().is_some() || boundary_weak.upgrade().is_some() {
    assert!(Instant::now() < release_deadline, "keep-alive leaked extension registry or executor after termination");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
  }
}

// #1229: When `BootstrapSetup::with_default_execution_context` supplies an
// asynchronous `TaskExecutor` (running tasks on a separate thread), waking a
// pending `CoordinatedShutdown` task must advance shutdown into
// `actor-system-terminate` on that executor without requiring explicit
// `run_one()` / `run_until_idle()` calls, after which driving the system
// completes `TerminationFuture` (#1964).
#[test]
fn coordinated_shutdown_waker_completes_without_manual_drive_with_async_bootstrap_execution_context() {
  struct SpawnTaskExecutor;

  impl TaskExecutor for SpawnTaskExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      thread::spawn(task);
      Ok(())
    }
  }

  let (done_tx, done_rx) = mpsc::channel();
  let worker = thread::spawn(move || {
    let worker_thread = thread::current().id();
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(SpawnTaskExecutor)));
    let mut system =
      ActorSystem::with_setup("CoordinatedShutdownAsyncBootstrap", Arc::new(ChannelBoundary::new()), setup);
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");

    let state = Arc::new(Mutex::new((false, None::<task::Waker>)));
    let (polled_tx, polled_rx) = mpsc::channel();
    let polled_tx = Mutex::new(Some(polled_tx));
    let task_state = Arc::clone(&state);
    co.add_task("service-stop", "async-bootstrap-wake", move || {
      let state = Arc::clone(&task_state);
      let polled_tx = polled_tx.lock().unwrap().take();
      let mut polled_tx = polled_tx;
      Box::pin(future::poll_fn(move |cx| {
        let mut guard = state.lock().unwrap();
        if guard.0 {
          task::Poll::Ready(Ok(()))
        } else {
          guard.1 = Some(cx.waker().clone());
          drop(guard);
          if let Some(tx) = polled_tx.take() {
            let _ = tx.send(());
          }
          task::Poll::Pending
        }
      }))
    })
    .unwrap();

    let (terminate_phase_tx, terminate_phase_rx) = mpsc::channel();
    let terminate_phase_tx = Mutex::new(Some(terminate_phase_tx));
    co.add_task("actor-system-terminate", "observe-async-bootstrap-phase", move || {
      let tx = terminate_phase_tx.lock().unwrap().take();
      async move {
        if let Some(tx) = tx {
          let _ = tx.send(thread::current().id());
        }
        Ok(())
      }
    })
    .unwrap();

    let terminated = system.terminate();
    polled_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("first poll ran");
    assert!(!terminated.is_completed(), "task must still be pending before wake");

    let waker = {
      let mut guard = state.lock().unwrap();
      guard.0 = true;
      guard.1.take().expect("first poll registered a waker")
    };
    waker.wake();

    // Must advance asynchronously via `SpawnTaskExecutor` into
    // `actor-system-terminate` without any manual `run_one()` or
    // `run_until_idle()` call.
    let phase_thread = terminate_phase_rx
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
      .expect("CoordinatedShutdown did not advance asynchronously with async BootstrapSetup execution context");
    assert_ne!(phase_thread, worker_thread, "continuation ran off the caller thread");

    // `final_terminate` only starts termination (#1964); driving the system
    // completes `TerminationFuture`.
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    while !terminated.is_completed() {
      assert!(
        std::time::Instant::now() < deadline,
        "TerminationFuture did not complete after driving async BootstrapSetup termination"
      );
      system.run_until_idle();
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    }
    assert!(system.when_terminated().is_completed());
    drop(system);
    let _ = done_tx.send(());
  });
  done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("async BootstrapSetup CoordinatedShutdown did not complete");
  worker.join().expect("worker thread panicked");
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

struct RecordingExitBoundary {
  inner: ChannelBoundary,
  process_exit: Arc<RecordingProcessExit>,
}

impl RecordingExitBoundary {
  fn new(process_exit: Arc<RecordingProcessExit>) -> Self {
    Self { inner: ChannelBoundary::new(), process_exit }
  }
}

impl ShardBoundary for RecordingExitBoundary {
  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::clone(&self.process_exit) as Arc<dyn ProcessExit>)
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }
}

fn run_with_exit_recorder<R: Reason + 'static>(
  name: &str,
  config: CoordinatedShutdownConfig,
  reason: R,
) -> (bool, Vec<i32>) {
  let recorder = Arc::new(RecordingProcessExit::default());
  let settings = CoordinatedShutdownSettings::try_from(config).unwrap();
  let mut system = ActorSystem::with_setup(
    name,
    Arc::new(RecordingExitBoundary::new(Arc::clone(&recorder))),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let co = system.register_extension(&CoordinatedShutdownId).unwrap();
  let result = co.run(reason);
  system.run_until_idle();
  assert!(matches!(result.result(), Some(Ok(()))));
  (system.when_terminated().is_completed(), recorder.codes())
}

// #144: CoordinatedShutdown must not exit the process when exit-jvm (exit_process) is off.
#[test]
fn coordinated_shutdown_must_not_exit_process_when_exit_process_is_off() {
  let config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: false,
    exit_code: 42,
    ..CoordinatedShutdownConfig::default()
  };
  let (terminated, codes) = run_with_exit_recorder("exitProcessOff", config, UnknownReason);
  assert!(terminated);
  assert!(codes.is_empty());
}

// #144: CoordinatedShutdown must exit the process with exit_code after terminating
// the actor system when both terminate_actor_system and exit_process are on.
#[test]
fn coordinated_shutdown_must_exit_process_after_terminating_actor_system_when_exit_process_is_on() {
  let config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: true,
    exit_code: 17,
    ..CoordinatedShutdownConfig::default()
  };
  let (terminated, codes) = run_with_exit_recorder("exitProcessAfterTerminate", config, UnknownReason);
  assert!(terminated);
  assert_eq!(codes, vec![17]);
}

// #144: CoordinatedShutdown must exit the process immediately without terminating
// the actor system when terminate_actor_system is off and exit_process is on.
#[test]
fn coordinated_shutdown_must_exit_process_immediately_when_terminate_is_off_and_exit_process_is_on() {
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: false,
    terminate_actor_system: false,
    exit_process: true,
    exit_code: 23,
    ..CoordinatedShutdownConfig::default()
  };
  let (terminated, codes) = run_with_exit_recorder("exitProcessImmediate", config, UnknownReason);
  assert!(!terminated);
  assert_eq!(codes, vec![23]);
}

// #144: CoordinatedShutdown must apply per-reason exit_process and exit_code overrides.
#[test]
fn coordinated_shutdown_must_apply_per_reason_exit_process_and_exit_code_overrides() {
  #[derive(Debug)]
  struct CustomExitReason;
  impl Reason for CustomExitReason {}

  let downing_config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: true,
    exit_code: 0,
    ..CoordinatedShutdownConfig::default()
  };
  let (_, codes) = run_with_exit_recorder("exitProcessClusterDowning", downing_config, ClusterDowningReason);
  assert_eq!(codes, vec![-1]);

  let mut custom_config = CoordinatedShutdownConfig {
    terminate_actor_system: true,
    exit_process: false,
    exit_code: 0,
    ..CoordinatedShutdownConfig::default()
  };
  custom_config.reason_overrides.insert(
    TypeId::of::<CustomExitReason>(),
    ShutdownReasonOverride { terminate_actor_system: None, exit_process: Some(true), exit_code: Some(42) },
  );
  let (_, codes) = run_with_exit_recorder("exitProcessCustomOverride", custom_config, CustomExitReason);
  assert_eq!(codes, vec![42]);
}

// #2608: CoordinatedShutdown phases and timeouts must run on the internal
// dispatcher (`CoordinatedShutdown.scala:715-717,741-766`,
// `reference.conf:638-651`), so blocking the default dispatcher cannot stall
// shutdown.
#[test]
fn a_shutdown_task_runs_on_the_internal_dispatcher() {
  const SYSTEM_NAME: &str = "ShutdownInternalDispatcher";
  let one_thread = Arc::new(ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(1).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);

  let (report, thread_names) = mpsc::channel();
  let shutdown = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  shutdown
    .add_task("service-stop", "report-thread", move || {
      let _ = report.send(thread::current().name().unwrap_or("").to_string());
      ready(Ok(()))
    })
    .expect("the task is added");
  let result = shutdown.run(UnknownReason);

  let thread_name = thread_names
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("the shutdown task ran");
  let internal = format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-");
  assert!(thread_name.starts_with(&internal), "the task ran on {thread_name:?}, expected prefix {internal:?}");
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while !result.is_completed() {
    assert!(Instant::now() < deadline, "CoordinatedShutdown did not complete");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
  }
  assert!(matches!(result.result(), Some(Ok(()))));
}

#[test]
fn a_shutdown_task_runs_and_times_out_while_the_default_dispatcher_is_blocked() {
  struct Blocker {
    entered: Arc<Mutex<mpsc::Sender<()>>>,
    release: Arc<Mutex<mpsc::Receiver<()>>>,
  }

  impl Actor for Blocker {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.entered.lock().unwrap().send(()).unwrap();
      let _ = self.release.lock().unwrap().recv();
      Ok(())
    }
  }

  let one_thread = Arc::new(ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(1).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread, Throughput::new(5));
  let mut config = CoordinatedShutdownConfig::default();
  config.phases.insert(
    "service-stop".to_owned(),
    ShutdownPhaseConfig {
      depends_on: ["service-requests-done".to_owned()].into(),
      timeout: Some(TestTimeFactor::from_env().dilated(Duration::from_millis(50))),
      recover: Some(true),
      enabled: Some(true),
    },
  );
  let settings = CoordinatedShutdownSettings::try_from(config).expect("valid config");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(settings);
  let mut system = ActorSystem::with_setup("ShutdownBlockedDefault", Arc::new(ChannelBoundary::new()), setup);

  let (entered, has_entered) = mpsc::channel();
  let (release, released) = mpsc::channel();
  let entered = Arc::new(Mutex::new(entered));
  let released = Arc::new(Mutex::new(released));
  let blocker =
    system.actor_of(Props::new(move || Blocker { entered: Arc::clone(&entered), release: Arc::clone(&released) }));
  blocker.tell("block", system.dead_letters());
  has_entered
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("the actor holds the only default dispatcher thread");

  let (ran_tx, ran_rx) = mpsc::channel();
  let (after_timeout_tx, after_timeout_rx) = mpsc::channel();
  let shutdown = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  shutdown
    .add_task("service-stop", "never-ends", move || {
      let _ = ran_tx.send(());
      Box::pin(future::pending())
    })
    .expect("task added");
  shutdown
    .add_task("before-cluster-shutdown", "after-timeout", move || {
      let _ = after_timeout_tx.send(());
      ready(Ok(()))
    })
    .expect("task added");
  drop(shutdown.run(UnknownReason));

  let ran = ran_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2)));
  let after_timeout = after_timeout_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2)));

  release.send(()).expect("the blocker actor still waits");
  assert!(ran.is_ok(), "shutdown task did not run while the default dispatcher was blocked");
  assert!(after_timeout.is_ok(), "phase timeout did not fire while the default dispatcher was blocked");
}

// #2608: the shutdown phases run on the internal dispatcher, and the termination
// callbacks still run on the default one (`ActorSystem.scala:1031,1335-1363`).
#[test]
fn termination_callbacks_run_on_the_default_dispatcher() {
  const SYSTEM_NAME: &str = "CallbacksDefaultDispatcher";
  let threads = Arc::new(ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  let (report, thread_names) = mpsc::channel();
  system
    .register_on_termination(move || {
      let _ = report.send(thread::current().name().unwrap_or("").to_string());
    })
    .expect("the callback is registered");
  drop(system.terminate());

  let thread_name = thread_names
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5)))
    .expect("the termination callback ran");
  let default = format!("{SYSTEM_NAME}-{DEFAULT_DISPATCHER_ID}-");
  assert!(thread_name.starts_with(&default), "the callback ran on {thread_name:?}, expected prefix {default:?}");
}

// #2608: a system without a default executor is driven by its caller. Its drop
// must not wait for threads that never end the system.
#[test]
fn dropping_a_caller_driven_system_does_not_wait_for_a_pool() {
  let setup = ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)));
  let mut system = ActorSystem::with_setup("CallerDrivenDrop", Arc::new(ChannelBoundary::new()), setup);
  system.run_until_idle();
  let started = Instant::now();
  drop(system);
  let took = started.elapsed();
  assert!(took < TestTimeFactor::from_env().dilated(Duration::from_secs(10)), "the drop took {took:?}");
}
