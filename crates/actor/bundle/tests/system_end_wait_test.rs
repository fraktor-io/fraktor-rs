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

//! What a caller that waits for the end of an actor system does while threads
//! of the system's pools still run its actors (#2480): `terminate_and_run`, and
//! the drop of the system.
//!
//! In Pekko a thread that waits for `whenTerminated` blocks
//! (`ActorSystem.scala:1137-1141`), and the dispatcher threads finish the
//! termination meanwhile.
//!
//! Every wait under test runs on a thread of its own ([`IS_WAITER`]), so a
//! wait that never returns fails the test at its limit instead of holding it.

use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::settings::{
  CoordinatedShutdownConfig, CoordinatedShutdownSettings,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Identify, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
  WakeSignalFactory,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
#[cfg(feature = "tokio")]
use {
  fraktor_actor_adaptor_tokio::TokioSpawner, fraktor_actor_kernel::kernel::executor::ShardBoundary,
  fraktor_actor_kernel::kernel::message::Envelope, fraktor_actor_port::supervision::FailureCatcher,
  fraktor_actor_port::thread::ThreadSpawner, fraktor_actor_port::TaskSpawner, tokio::runtime::Builder,
};

thread_local! {
  /// Whether a test watches the waits of this thread.
  static IS_WAITER: Cell<bool> = const { Cell::new(false) };
}

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// The limit of what a test expects to happen soon.
fn soon() -> Duration {
  dilated(Duration::from_secs(10))
}

/// Waits until `done` holds, failing with `what` once [`soon`] has passed.
fn await_condition(what: &str, done: impl Fn() -> bool) {
  let deadline = Instant::now() + soon();
  while !done() {
    assert!(Instant::now() < deadline, "{what}");
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

/// How the waiting thread sleeps on the signals of its system.
#[derive(Default)]
struct Sleeps {
  since: Mutex<Option<Instant>>,
  timed_out: AtomicUsize,
}

impl Sleeps {
  /// Waits until one sleep has lasted, which a thread that looks for work
  /// over and over never does.
  fn await_a_lasting_one(&self) {
    let lasting = dilated(Duration::from_millis(50));
    await_condition("the waiting thread sleeps on a signal", || {
      self.since.lock().unwrap().is_some_and(|since| since.elapsed() >= lasting)
    });
  }
}

struct WatchedSignal {
  inner: Box<dyn WakeSignal>,
  sleeps: Arc<Sleeps>,
}

impl WakeSignal for WatchedSignal {
  fn notify(&self) {
    self.inner.notify();
  }

  fn wait(&self, max: Duration) -> bool {
    if !IS_WAITER.get() {
      return self.inner.wait(max);
    }
    *self.sleeps.since.lock().unwrap() = Some(Instant::now());
    let raised = self.inner.wait(max);
    *self.sleeps.since.lock().unwrap() = None;
    if !raised {
      self.sleeps.timed_out.fetch_add(1, Ordering::SeqCst);
    }
    raised
  }
}

struct WatchedSignals(Arc<Sleeps>);

impl WakeSignalFactory for WatchedSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(WatchedSignal { inner: CondvarSignalFactory.new_signal(), sleeps: Arc::clone(&self.0) })
  }
}

/// Where a run stops until the test lets it go, or until the test ends.
struct Gate {
  entered: mpsc::Sender<()>,
  release: Mutex<mpsc::Receiver<()>>,
}

impl Gate {
  fn new() -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (entered, reached) = mpsc::channel();
    let (let_go, release) = mpsc::channel();
    (Arc::new(Self { entered, release: Mutex::new(release) }), reached, let_go)
  }

  fn hold(&self) {
    if self.entered.send(()).is_ok() {
      self.release.lock().unwrap().recv().unwrap_or_default();
    }
  }
}

/// Stops at `gate` in its `receive`, and counts itself in `stopped` once its
/// `post_stop` runs.
struct Held {
  gate: Arc<Gate>,
  stopped: Arc<AtomicUsize>,
}

impl Actor for Held {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.gate.hold();
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn thread_pool(threads: usize) -> Arc<dyn DispatcherExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(threads).expect("a thread")))
}

fn fork_join_pool(threads: usize) -> Arc<dyn DispatcherExecutorFactory> {
  Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(threads).expect("a thread")))
}

/// The executors of `pool`, which refuse every task once `refuses` is set.
struct RefusingPool {
  pool: Arc<dyn DispatcherExecutorFactory>,
  refuses: Arc<AtomicBool>,
}

struct Refusing {
  executor: Box<dyn DispatcherExecutor>,
  refuses: Arc<AtomicBool>,
}

impl DispatcherExecutor for Refusing {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.refuses.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task).into());
    }
    self.executor.execute(task)
  }

  fn shutdown(&self) {
    self.executor.shutdown();
  }
}

impl DispatcherExecutorFactory for RefusingPool {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Refusing { executor: self.pool.create(name), refuses: Arc::clone(&self.refuses) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// A system whose default dispatcher runs on `pool`, and whose waits `sleeps`
/// watches. Its `terminate` starts the end at once, without a coordinated
/// shutdown.
fn system_on(name: &str, pool: Arc<dyn DispatcherExecutorFactory>, sleeps: &Arc<Sleeps>) -> ActorSystem {
  let config = CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..Default::default() };
  let shutdown = CoordinatedShutdownSettings::try_from(config).expect("valid shutdown settings");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(WatchedSignals(Arc::clone(sleeps)))))
    .with_setup(shutdown)
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Runs `work` on a thread that the test watches, and reports when it returns.
fn on_the_waiter<R: Send + 'static>(work: impl FnOnce() -> R + Send + 'static) -> mpsc::Receiver<R> {
  let (returned, done) = mpsc::channel();
  thread::spawn(move || {
    IS_WAITER.set(true);
    let result = work();
    drop(returned.send(result));
  });
  done
}

/// Drops a system on the thread that Tokio's adaptor starts for it, and reports when
/// the drop returns. Only such a thread, which its host controls, may wait in a drop.
#[cfg(feature = "tokio")]
fn dropped_where_it_may_wait(system: ActorSystem) -> mpsc::Receiver<()> {
  struct Then<F: FnMut()>(F);

  impl<F: FnMut()> Drop for Then<F> {
    fn drop(&mut self) {
      (self.0)();
    }
  }

  let runtime = Builder::new_current_thread().build().expect("a runtime starts");
  let (returned, done) = mpsc::channel();
  let first = Then(|| IS_WAITER.set(true));
  let last = Then(move || returned.send(()).unwrap_or_default());
  // The parts of a tuple are dropped in their order.
  TokioSpawner::new(runtime.handle()).detached_dropper()((first, system, last));
  done
}

/// Ends `system` with `terminate_and_run`, and hands it back.
fn ends(mut system: ActorSystem) -> ActorSystem {
  drop(system.terminate_and_run());
  system
}

fn end_on_the_waiter(system: ActorSystem) -> mpsc::Receiver<ActorSystem> {
  on_the_waiter(move || ends(system))
}

/// A caller that `wait` lets end a system while an actor of it runs on `pool`
/// waits for that run, asleep: only a signal ends its sleeps, and the end is
/// complete when the call returns. `meanwhile` runs while the caller sleeps.
fn a_caller_sleeps_until_the_run_ends<R: Send + 'static>(
  name: &str,
  pool: Arc<dyn DispatcherExecutorFactory>,
  wait: impl FnOnce(ActorSystem) -> mpsc::Receiver<R>,
  meanwhile: impl FnOnce(),
) {
  let sleeps = Arc::new(Sleeps::default());
  let stopped = Arc::new(AtomicUsize::new(0));
  let mut system = system_on(name, pool, &sleeps);
  let (gate, entered, let_go) = Gate::new();
  let held = Arc::clone(&stopped);
  let actor = system.actor_of(Props::new(move || Held { gate: Arc::clone(&gate), stopped: Arc::clone(&held) }));
  actor.tell("go", system.dead_letters());
  entered.recv_timeout(soon()).expect("the actor runs on the pool");
  let end = system.when_terminated();

  let ended = wait(system);
  sleeps.await_a_lasting_one();
  assert!(ended.try_recv().is_err(), "the call waits for the run");
  meanwhile();
  let_go.send(()).expect("the actor waits for the test");

  let _system = ended.recv_timeout(soon()).expect("the call returns once the run has ended");
  assert!(end.is_completed(), "the system has ended when the call returns");
  assert_eq!(stopped.load(Ordering::SeqCst), 1, "the actor has stopped");
  assert_eq!(sleeps.timed_out.load(Ordering::SeqCst), 0, "a signal ended every sleep");
}

#[test]
fn terminate_and_run_sleeps_until_the_run_on_a_thread_pool_ends() {
  a_caller_sleeps_until_the_run_ends("TerminateThreadPool", thread_pool(2), end_on_the_waiter, || {});
}

#[test]
fn terminate_and_run_sleeps_until_the_run_on_a_fork_join_pool_ends() {
  a_caller_sleeps_until_the_run_ends("TerminateForkJoin", fork_join_pool(2), end_on_the_waiter, || {});
}

#[cfg(feature = "tokio")]
#[test]
fn a_drop_sleeps_until_the_run_on_a_thread_pool_ends() {
  a_caller_sleeps_until_the_run_ends("DropThreadPool", thread_pool(2), dropped_where_it_may_wait, || {});
}

#[cfg(feature = "tokio")]
#[test]
fn a_drop_sleeps_until_the_run_on_a_fork_join_pool_ends() {
  a_caller_sleeps_until_the_run_ends("DropForkJoin", fork_join_pool(2), dropped_where_it_may_wait, || {});
}

/// When the default dispatcher's executor refuses the termination-callbacks task
/// twice, Pekko logs the rejection, runs no callback, and `when_terminated` does
/// not complete (`ActorSystem.scala:1031-1033`, `AbstractDispatcher.scala:220-224`);
/// dropping the system releases its scheduler and pools cleanly without hanging.
#[test]
fn a_refusing_default_dispatcher_logs_and_leaves_termination_incomplete() {
  let refuses = Arc::new(AtomicBool::new(false));
  let pool = Arc::new(RefusingPool { pool: thread_pool(2), refuses: Arc::clone(&refuses) });
  let sleeps = Arc::new(Sleeps::default());
  let limit = dilated(Duration::from_millis(80));
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: false,
    close_actor_system_timeout: limit,
    ..Default::default()
  };
  let shutdown = CoordinatedShutdownSettings::try_from(config).expect("valid shutdown settings");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(WatchedSignals(Arc::clone(&sleeps)))))
    .with_setup(shutdown)
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)));
  let system = ActorSystem::with_setup("TerminateRefusingPool", Arc::new(ChannelBoundary::new()), setup);
  let callback_ran = Arc::new(AtomicBool::new(false));
  system
    .register_on_termination({
      let callback_ran = Arc::clone(&callback_ran);
      move || {
        callback_ran.store(true, Ordering::SeqCst);
      }
    })
    .expect("callback registration succeeds");
  let end = system.when_terminated();

  refuses.store(true, Ordering::SeqCst);
  drop(system.terminate());
  // Dropping the system after close_actor_system_timeout finishes cleanly while
  // no callback ran and `when_terminated` stayed incomplete.
  let dropped = on_the_waiter(move || drop(system));
  dropped.recv_timeout(soon()).expect("drop releases refused system cleanly");
  assert!(!callback_ran.load(Ordering::SeqCst), "refused default dispatcher ran no callback");
  assert!(!end.is_completed(), "when_terminated does not complete when callbacks task is refused");
}

/// Refuses every task of the default dispatcher once `refuses` is set, and none of the
/// other dispatchers.
struct RefusingDefaultPool {
  pool: Arc<dyn DispatcherExecutorFactory>,
  refuses: Arc<AtomicBool>,
}

impl DispatcherExecutorFactory for RefusingDefaultPool {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let refuses = if name.contains("default-dispatcher") { Arc::clone(&self.refuses) } else { Arc::default() };
    Box::new(Refusing { executor: self.pool.create(name), refuses })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Sets the flag when it stops. `/system` stops its children only once `/user` has ended.
struct RefusesWhenItStops(Arc<AtomicBool>);

impl Actor for RefusesWhenItStops {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// `/` has ended, and only the task of the termination callbacks is refused. The drop then
/// closes the system by force, and that must not complete `when_terminated` either:
/// Pekko completes it only from that task (`ActorSystem.scala:1335-1342`,
/// `Dispatcher.scala:103-118`).
#[test]
fn a_drop_after_refused_termination_callbacks_leaves_termination_incomplete() {
  let refuses = Arc::new(AtomicBool::new(false));
  let pool = Arc::new(RefusingDefaultPool { pool: thread_pool(2), refuses: Arc::clone(&refuses) });
  let mut system = system_on("TerminateRefusedCallbacks", pool, &Arc::default());
  let flag = Arc::clone(&refuses);
  system.system_actor_of(Props::new(move || RefusesWhenItStops(Arc::clone(&flag))), "refuser").expect("it starts");
  let callback_ran = Arc::new(AtomicBool::new(false));
  let ran = Arc::clone(&callback_ran);
  system.register_on_termination(move || ran.store(true, Ordering::SeqCst)).expect("the system takes a callback");
  let end = system.when_terminated();
  let scheduler = Arc::downgrade(&system.scheduler());

  let dropped = on_the_waiter(move || drop(system));

  dropped.recv_timeout(soon()).expect("the drop returns");
  await_condition("the end comes to the actors of /system", || refuses.load(Ordering::SeqCst));
  assert!(!callback_ran.load(Ordering::SeqCst), "the refused task runs no callback");
  await_condition("the callback is gone", || Arc::strong_count(&callback_ran) == 1);
  await_condition("the handed-over system releases its scheduler", || scheduler.upgrade().is_none());
  assert!(!end.is_completed(), "a forced close completes nothing after the refusal");
}

/// A guardian takes what it is sent one at a time. The function that gets the
/// first answer of `/system` ends the system inside that delivery, so the second
/// question waits for the call to return, and the call must not wait for it.
#[test]
fn terminate_and_run_inside_a_delivery_of_a_guardian_leaves_the_next_one() {
  let mut system = system_on("TerminateInADelivery", thread_pool(1), &Arc::default());
  let end = system.when_terminated();
  let (gate, entered, let_go) = Gate::new();
  let actor = system.actor_of(Props::new(move || Held { gate: Arc::clone(&gate), stopped: Arc::default() }));
  let to_end = Arc::new(Mutex::new(None));
  let (returned, ended) = mpsc::channel();
  let answers = system.function_ref("ends-the-system", {
    let to_end = Arc::clone(&to_end);
    move |_, _| {
      if let Some(system) = to_end.lock().unwrap().take() {
        drop(returned.send(ends(system)));
      }
    }
  });
  let guardian = system.resolve_actor_ref(&answers.path().parent());

  actor.tell("go", system.dead_letters());
  entered.recv_timeout(soon()).expect("the actor has the only thread of the pool");
  // `/system` runs on the internal dispatcher, which the actor does not hold. The lock
  // keeps the first answer until both questions are sent and the system is there to end.
  let mut slot = to_end.lock().unwrap();
  for question in ["first", "second"] {
    guardian.tell(Identify::new(question), answers.clone());
  }
  *slot = Some(system);
  drop(slot);
  let_go.send(()).expect("the actor waits for the test");

  let _system = ended.recv_timeout(soon()).expect("the call returns inside the delivery");
  await_condition("the system ends after the delivery", || end.is_completed());
}

/// `terminate_and_run` waits for a termination callback that a thread of the
/// pool runs, asleep, once the system has closed.
#[test]
fn terminate_and_run_sleeps_while_a_pool_thread_runs_the_termination_callbacks() {
  let sleeps = Arc::new(Sleeps::default());
  let mut system = system_on("TerminateAndRunCallback", thread_pool(1), &sleeps);
  let (gate, entered, let_go) = Gate::new();
  let ran = Arc::new(AtomicBool::new(false));
  system
    .register_on_termination({
      let ran = Arc::clone(&ran);
      move || {
        gate.hold();
        ran.store(true, Ordering::SeqCst);
      }
    })
    .expect("a running system takes a termination callback");
  drop(system.terminate());
  entered.recv_timeout(soon()).expect("a thread of the pool runs the callback");

  let ended = on_the_waiter(move || {
    let end = system.terminate_and_run();
    (end.is_completed(), system)
  });
  sleeps.await_a_lasting_one();
  assert!(ended.try_recv().is_err(), "the call waits for the callback");
  let_go.send(()).expect("the callback waits for the test");

  let (completed, _system) = ended.recv_timeout(soon()).expect("the call returns once the callback has run");
  assert!(completed && ran.load(Ordering::SeqCst), "the system has ended when the call returns");
}

/// A boundary on which no caller may wait for the end of a system.
#[cfg(feature = "tokio")]
struct NeverBlocks(ChannelBoundary);

#[cfg(feature = "tokio")]
impl ShardBoundary for NeverBlocks {
  fn may_block_caller(&self) -> bool {
    false
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.0.thread_spawner()
  }

  fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.0.internal_dispatcher_executor_factory()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }
}

/// Drops a system on a thread that may wait, while an actor of it runs, and lets the
/// actor go after that. Returns how long the drop took. The system ends by itself then.
#[cfg(feature = "tokio")]
fn time_of_a_drop_while_an_actor_runs(name: &str, boundary: Arc<dyn ShardBoundary>, limit: Duration) -> Duration {
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: false,
    close_actor_system_timeout: limit,
    ..Default::default()
  };
  let shutdown = CoordinatedShutdownSettings::try_from(config).expect("valid shutdown settings");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(shutdown)
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, thread_pool(2), Throughput::new(5)));
  let mut system = ActorSystem::with_setup(name, boundary, setup);
  let stopped = Arc::new(AtomicUsize::new(0));
  let (gate, entered, let_go) = Gate::new();
  let held = Arc::clone(&stopped);
  let actor = system.actor_of(Props::new(move || Held { gate: Arc::clone(&gate), stopped: Arc::clone(&held) }));
  actor.tell("go", system.dead_letters());
  entered.recv_timeout(soon()).expect("the actor runs on the pool");
  let end = system.when_terminated();

  let since = Instant::now();
  dropped_where_it_may_wait(system).recv_timeout(soon()).expect("the drop returns while the actor still runs");
  let took = since.elapsed();
  assert!(!end.is_completed(), "the system is still terminating while the actor is held");

  let_go.send(()).expect("the actor waits to be released");
  await_condition("the threads of the pool end the system", || end.is_completed());
  assert_eq!(stopped.load(Ordering::SeqCst), 1, "the actor stopped on a thread of the pool");
  took
}

#[cfg(feature = "tokio")]
#[test]
fn drop_respects_close_timeout_and_continues_on_background_threads() {
  let limit = dilated(Duration::from_millis(80));
  let took = time_of_a_drop_while_an_actor_runs("DropTimeout", Arc::new(ChannelBoundary::new()), limit);
  assert!(took >= limit, "the drop waited {took:?} of {limit:?}");
}

/// The same thread may wait, but the boundary has the last word.
#[cfg(feature = "tokio")]
#[test]
fn a_drop_does_not_wait_on_a_boundary_that_forbids_it() {
  let limit = soon() * 2;
  let took = time_of_a_drop_while_an_actor_runs("NeverBlocks", Arc::new(NeverBlocks(ChannelBoundary::new())), limit);
  assert!(took < limit, "the drop took {took:?}");
}
