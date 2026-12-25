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

//! `ActorContext::dispatcher` and futures that run to their end on it, on real
//! systems (#2587, stage 1b).
//!
//! In Pekko v2.0.0 a plugin actor starts the futures of its store on
//! `context.dispatcher` (`AsyncWriteJournal.scala:80-99`, `ActorCell.scala:177`), and
//! the call timeout of the circuit breaker ends the wait and not the future
//! (`CircuitBreaker.scala:804-857`). No case of a Pekko spec covers that by itself,
//! so the cases here are not counted in the ledger.
//!
//! The last part is about stores that wake a future while they hold a lock (#2684).
//! Pekko has no such case: a Scala `Future` completes once, by a callback, and nothing
//! polls it.

use std::cell::Cell;
use std::error::Error;
use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerError, CircuitBreakerSettings,
};
use fraktor_actor_kernel::kernel::pattern::detached::DetachedFuture;
use fraktor_actor_kernel::kernel::pattern::pipe_to;
use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const POOL: &str = "plugin-dispatcher";
const PINNED: &str = "pinned-dispatcher";
/// What the thread of the scheduler has in its name, where others have their dispatcher
/// (`ActorSystem.scala:1177-1185`).
const SCHEDULER: &str = "scheduler";

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

fn arrives<T>(received: &Receiver<T>, what: &str) -> T {
  received.recv_timeout(limit()).unwrap_or_else(|error| panic!("{what}: {error}"))
}

fn system(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn threads() -> Arc<ForkJoinExecutorFactory> {
  Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")))
}

/// The default dispatcher and the one of the plugins, on threads of their own, so
/// that nobody has to drive the system.
fn on_threads() -> Dispatchers {
  Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5)).with_executor(
    POOL,
    threads(),
    Throughput::new(5),
  )
}

fn thread_name() -> String {
  thread::current().name().unwrap_or("").to_string()
}

/// Runs what the test gives it as it starts, in its own delivery.
struct Starter<F>(F);

impl<F: FnMut(&mut ActorContext<'_>) + Send + 'static> Actor for Starter<F> {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    (self.0)(context);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Starts an actor on `dispatcher` that calls `start`.
fn start_on(
  system: &mut ActorSystem,
  dispatcher: Option<&str>,
  start: impl FnMut(&mut ActorContext<'_>) + Clone + Send + Sync + 'static,
) {
  let props = Props::new(move || Starter(start.clone()));
  let props = match dispatcher {
    | Some(id) => props.with_dispatcher(id),
    | None => props,
  };
  let _started = system.actor_of(props);
}

/// The dispatcher of an actor that runs on `id`, and the thread the actor ran on.
fn dispatcher_of(system: &mut ActorSystem, id: Option<&str>) -> (Arc<dyn TaskExecutor>, String) {
  let (send, received) = channel();
  start_on(system, id, move |context| send.send((context.dispatcher(), thread_name())).expect("the test waits"));
  arrives(&received, "the actor starts")
}

/// The thread on which `dispatcher` runs a task that a thread of no system brings.
fn runs_on(dispatcher: &Arc<dyn TaskExecutor>) -> String {
  let (send, received) = channel();
  let dispatcher = Arc::clone(dispatcher);
  let bringing = thread::Builder::new().name("store-thread".to_string());
  let bringing = bringing
    .spawn(move || dispatcher.execute(Box::new(move || send.send(thread_name()).expect("the test waits"))))
    .expect("the thread starts");
  let name = arrives(&received, "the task runs");
  bringing.join().expect("the dispatcher takes the task");
  name
}

#[test]
fn the_dispatcher_of_an_actor_is_the_one_it_runs_on() {
  let calling = DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let dispatchers = on_threads().with_pinned(PINNED, threads()).with_config_if_absent(calling);
  let mut system = system("ContextDispatcher", dispatchers);
  for (id, prefix) in [
    (None, "ContextDispatcher-pekko.actor.default-dispatcher-"),
    (Some(POOL), "ContextDispatcher-plugin-dispatcher-"),
    (Some(PINNED), "ContextDispatcher-pinned-dispatcher-"),
  ] {
    let (dispatcher, actor_thread) = dispatcher_of(&mut system, id);
    let task_thread = runs_on(&dispatcher);
    assert!(actor_thread.starts_with(prefix), "{id:?}: the actor ran on {actor_thread}");
    assert!(task_thread.starts_with(prefix), "{id:?}: the task ran on {task_thread}");
  }

  let (dispatcher, _) = dispatcher_of(&mut system, Some(CALLING_THREAD_DISPATCHER_ID));
  assert_eq!(runs_on(&dispatcher), "store-thread", "a calling-thread dispatcher runs a task where it comes from");
}

/// The default task executor of timers runs a task in place here, because the test
/// drives the system. `context.dispatcher` never runs it on a thread of a store.
#[test]
fn the_default_dispatcher_of_a_system_driven_by_hand_keeps_tasks_off_the_caller() {
  let mut system = ActorSystem::new("ContextDispatcherByHand", Arc::new(ChannelBoundary::new()));
  let (send, received) = channel();
  start_on(&mut system, None, move |context| send.send(context.dispatcher()).expect("the test waits"));
  system.run_until_idle();
  let dispatcher = received.try_recv().expect("the actor started");
  let ran_on = runs_on(&dispatcher);
  assert!(ran_on.starts_with("ContextDispatcherByHand-pekko.actor.default-dispatcher-"), "ran on {ran_on}");
}

/// A write that ends when the test says so.
#[derive(Default)]
struct WriteState {
  done: bool,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct Store(Arc<Mutex<WriteState>>);

impl Store {
  /// Ends the write on a thread of its own, as a client library does.
  fn finish(&self) {
    let store = self.clone();
    thread::spawn(move || {
      let waker = {
        let mut state = store.0.lock().unwrap();
        state.done = true;
        state.waker.take()
      };
      waker.expect("the write waits").wake();
    })
    .join()
    .expect("the wake does not fail the thread of the store");
  }
}

/// The write as the plugin sees it. It reports the thread of its last poll.
struct Write {
  store: Store,
  ended: Sender<String>,
}

impl Future for Write {
  type Output = Result<(), &'static str>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let mut state = self.store.0.lock().unwrap();
    if state.done {
      self.ended.send(thread_name()).ok();
      return Poll::Ready(Ok(()));
    }
    state.waker = Some(context.waker().clone());
    Poll::Pending
  }
}

/// Starts a write from an actor of the plugin dispatcher, behind a breaker with
/// `call_timeout`. Returns what the breaker answers and the end of the write.
fn write_through_breaker(
  system: &mut ActorSystem,
  store: &Store,
  call_timeout: Duration,
) -> (Receiver<Result<(), String>>, Receiver<String>) {
  let (answer, answered) = channel();
  let (end, ended) = channel();
  let store = store.clone();
  let (scheduler, clock) = (system.scheduler(), system.monotonic_clock().expect("the boundary has a clock"));
  start_on(system, Some(POOL), move |context| {
    let dispatcher = context.dispatcher();
    let settings = CircuitBreakerSettings::new(1, call_timeout, Duration::from_secs(60));
    let breaker = CircuitBreaker::new(Arc::clone(&scheduler), Arc::clone(&dispatcher), settings, Arc::clone(&clock));
    let write = Write { store: store.clone(), ended: end.clone() };
    let body = {
      let dispatcher = Arc::clone(&dispatcher);
      move || {
        Ok(async move {
          let written = DetachedFuture::start(write, dispatcher).await;
          written.map_err(ActorError::into_boxed_error)?.map_err(Into::into)
        })
      }
    };
    let call = breaker.call_with_circuit_breaker(body);
    let answer = answer.clone();
    drop(DetachedFuture::start(
      async move {
        let outcome: Result<(), CircuitBreakerError<Box<dyn Error + Send + Sync>>> = call.await;
        answer.send(outcome.map_err(|error| error.to_string())).ok();
      },
      dispatcher,
    ));
  });
  (answered, ended)
}

const PLUGIN_THREADS: &str = "-plugin-dispatcher-";

#[test]
fn a_write_ends_after_the_call_timeout_of_its_breaker() {
  let mut system = system("DetachedWrite", on_threads());
  let store = Store::default();
  let call_timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  let (answered, ended) = write_through_breaker(&mut system, &store, call_timeout);

  let error = arrives(&answered, "the breaker answers").expect_err("the write does not end in time");
  assert_eq!(error, TimeoutException::new("Circuit Breaker Timed out.").to_string());
  assert!(ended.try_recv().is_err(), "the write waits for its store");

  store.finish();
  let ran_on = arrives(&ended, "the write ends");
  assert!(ran_on.contains(PLUGIN_THREADS), "the write ended on {ran_on}");
}

#[test]
fn a_write_and_its_answer_end_after_the_system() {
  for terminate in [false, true] {
    let mut system = system("DetachedWriteAfterSystem", on_threads());
    let store = Store::default();
    let (started, starts) = channel();
    let (answered, ended) = write_through_breaker(&mut system, &store, Duration::ZERO);
    start_on(&mut system, Some(POOL), move |_| started.send(()).expect("the test waits"));
    arrives(&starts, "the actors start");
    let deadline = Instant::now() + limit();
    while store.0.lock().unwrap().waker.is_none() {
      assert!(Instant::now() < deadline, "the write starts");
      thread::yield_now();
    }
    if terminate {
      system.close().expect("the system closes");
    }
    drop(system);

    store.finish();
    let ran_on = arrives(&ended, "the write ends");
    assert!(ran_on.contains(PLUGIN_THREADS), "terminated first: {terminate}, the write ended on {ran_on}");
    assert_eq!(arrives(&answered, "the breaker answers"), Ok(()));
  }
}

thread_local! {
  /// Whether this thread is inside its store, which holds its lock meanwhile.
  static IN_STORE: Cell<bool> = const { Cell::new(false) };
}

/// Does `work` on a thread of a store that holds its lock meanwhile, as a client library
/// may. A step of a future that ran on this stack would wait for that lock for ever, so
/// each step notes where it ran instead of taking it.
fn in_store(work: impl FnOnce() + Send + 'static) {
  let store = thread::Builder::new().name("store-thread".to_string()).spawn(move || as_store(work));
  store.expect("the thread starts").join().expect("nothing unwinds into the store");
}

fn as_store(work: impl FnOnce()) {
  IN_STORE.set(true);
  work();
  IN_STORE.set(false);
}

/// What a future did, and where.
struct Step {
  what: &'static str,
  thread: String,
  in_store: bool,
}

/// Reports the steps of a future to the test.
#[derive(Clone)]
struct Steps(Sender<Step>);

impl Steps {
  fn note(&self, what: &'static str) {
    self.0.send(Step { what, thread: thread_name(), in_store: IN_STORE.get() }).ok();
  }
}

/// Checks that the next steps are `expected`, each on a thread named after `threads` and
/// none on the stack of the store.
fn expect_steps(steps: &Receiver<Step>, expected: &[&str], threads: &str) {
  for what in expected {
    let step = arrives(steps, &format!("{what} on {threads}"));
    assert_eq!(step.what, *what, "on {}", step.thread);
    assert!(!step.in_store, "{what} ran on the stack of the store");
    let number = step.thread.strip_prefix(threads).and_then(|rest| rest.parse::<u32>().ok());
    assert!(number.is_some(), "{what} ran on {}, not on {threads}<n>", step.thread);
  }
}

/// A read of a store that wakes it, or lets go of its waker, under a lock.
struct Read {
  store: Store,
  steps: Steps,
}

impl Future for Read {
  type Output = u32;

  /// The step is noted last, so that the store has the waker when the test hears of it.
  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<u32> {
    let mut state = self.store.0.lock().unwrap();
    let polled = if state.done {
      Poll::Ready(7)
    } else {
      state.waker = Some(context.waker().clone());
      Poll::Pending
    };
    self.steps.note("poll");
    polled
  }
}

impl Drop for Read {
  fn drop(&mut self) {
    self.steps.note("drop");
  }
}

/// A pool whose queue is full, so that each task runs on the thread that brings it
/// (`ThreadPoolBuilder.scala:316-321`), until it `refuses` them.
#[derive(Clone, Default)]
struct FullPool {
  refuses: Arc<AtomicBool>,
}

impl DispatcherExecutor for FullPool {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    if self.refuses.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task));
    }
    task.run();
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for FullPool {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// A system and the dispatcher of its actor. A read of that actor goes on at the
/// dispatcher `goes_on` when its store wakes it, and is let go at `ends` when the store
/// forgets it. In a system without any other threads both are the [`SCHEDULER`].
struct Host {
  name: &'static str,
  setup: ActorSystemSetup,
  actor: Option<&'static str>,
  goes_on: &'static str,
  ends: &'static str,
}

impl Host {
  fn threads(&self, dispatcher: &str) -> String {
    format!("{}-{dispatcher}-", self.name)
  }

  /// Starts a read from an actor. The test drives a system by hand up to here only.
  fn start_read(&self) -> (ActorSystem, Store, Receiver<Step>) {
    let mut system = ActorSystem::with_setup(self.name, Arc::new(ChannelBoundary::new()), self.setup.clone());
    let store = Store::default();
    let (steps, stepped) = channel();
    let (steps, read_of) = (Steps(steps), store.clone());
    start_on(&mut system, self.actor, move |context| {
      let read = Read { store: read_of.clone(), steps: steps.clone() };
      let steps = steps.clone();
      let answer = move |outcome: Result<u32, ActorError>| steps.note(outcome.map_or("failure", |_| "answer"));
      let read = DetachedFuture::start(read, context.dispatcher());
      read.on_complete(answer, Arc::new(InlineTaskExecutor::new()));
    });
    system.run_until_idle();
    let first = arrives(&stepped, self.name);
    assert_eq!((first.what, first.in_store), ("poll", false), "{}", self.name);
    (system, store, stepped)
  }
}

fn with_threads(dispatchers: Dispatchers) -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
}

/// A system whose default dispatcher runs its tasks on the thread that brings them,
/// because the execution context it was given does.
fn without_default_threads() -> ActorSystemSetup {
  let given = BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor::new()));
  with_threads(Dispatchers::with_defaults()).with_setup(given)
}

/// Each kind of dispatcher that an actor can have.
fn hosts() -> Vec<Host> {
  let calling = DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let full = on_threads().with_executor(POOL, Arc::new(FullPool::default()), Throughput::new(5));
  let mut internal_is_default = DispatchSettings::new();
  internal_is_default.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let host = |name, setup, actor, goes_on, ends| Host { name, setup, actor, goes_on, ends };
  let (default, internal) = (DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID);
  let pinned = on_threads().with_pinned(PINNED, threads());
  let calling = on_threads().with_config_if_absent(calling);
  let no_threads = without_default_threads().with_setup(internal_is_default);
  vec![
    host("StoreWakesDefault", with_threads(on_threads()), None, default, internal),
    host("StoreWakesPool", with_threads(on_threads()), Some(POOL), POOL, internal),
    host("StoreWakesPinned", with_threads(pinned), Some(PINNED), PINNED, internal),
    host("StoreWakesFullPool", with_threads(full), Some(POOL), internal, internal),
    host("StoreWakesCalling", with_threads(calling), Some(CALLING_THREAD_DISPATCHER_ID), internal, internal),
    host("StoreWakesGiven", without_default_threads(), None, internal, internal),
    host("StoreWakesByHand", ActorSystemSetup::empty(), None, default, default),
    host("StoreWakesScheduler", no_threads, None, SCHEDULER, SCHEDULER),
  ]
}

/// Ends the wait of a store, which then has the only waker of its read.
fn answer_in(store: &Store) -> Waker {
  let mut state = store.0.lock().unwrap();
  state.done = true;
  state.waker.take().expect("the read waits")
}

/// Ends `system`, terminated or only dropped.
fn end(mut system: ActorSystem, terminate: bool) {
  if terminate {
    system.close().expect("the system closes");
  }
  drop(system);
}

#[test]
fn a_store_wakes_a_read_under_its_lock() {
  for host in hosts() {
    let (_system, store, steps) = host.start_read();
    let waker = answer_in(&store);
    in_store(move || waker.wake());
    expect_steps(&steps, &["poll", "drop", "answer"], &host.threads(host.goes_on));
  }
}

#[test]
fn a_store_forgets_a_read_under_its_lock() {
  for host in hosts() {
    let (_system, store, steps) = host.start_read();
    let waker = answer_in(&store);
    in_store(move || drop(waker));
    expect_steps(&steps, &["drop"], &host.threads(host.ends));
  }
}

/// The store of this read is a task of the scheduler, whose next tick goes on with the read.
/// So the wake books a task from inside another one, for which the scheduler must not hold a
/// lock while it runs a task.
#[test]
fn a_task_of_the_scheduler_wakes_a_read_that_waits_for_its_next_tick() {
  let host = hosts().into_iter().find(|host| host.goes_on == SCHEDULER).expect("one has no threads");
  let (system, store, steps) = host.start_read();
  let waker = Mutex::new(Some(answer_in(&store)));
  let wake = FnSchedulerTask::new(move || {
    let waker = waker.lock().unwrap().take().expect("the task runs once");
    as_store(move || waker.wake());
  });
  let booked =
    system.scheduler().schedule_once(Duration::from_millis(1), Arc::new(wake), Arc::new(InlineTaskExecutor::new()));
  let _booked = booked.expect("the scheduler takes the task");
  expect_steps(&steps, &["poll", "drop", "answer"], &host.threads(host.goes_on));
}

/// Pekko's dispatchers run the tasks of a system that has ended as well
/// (`AbstractDispatcher.scala:226-262`). The executor of a pinned actor ends with it, and
/// the default dispatcher then has its tasks
/// (`docs/pekko-differences/2399-pinned-late-task.yaml`).
#[test]
fn a_store_wakes_a_read_under_its_lock_after_the_system() {
  for terminate in [false, true] {
    for host in hosts().into_iter().filter(|host| host.goes_on != SCHEDULER) {
      let (system, store, steps) = host.start_read();
      end(system, terminate);
      let waker = answer_in(&store);
      in_store(move || waker.wake());
      let goes_on = if host.goes_on == PINNED { DEFAULT_DISPATCHER_ID } else { host.goes_on };
      expect_steps(&steps, &["poll", "drop", "answer"], &host.threads(goes_on));
    }
  }
}

/// Nobody can poll a read on a system without any threads once that system is dropped.
#[test]
fn a_system_without_threads_takes_its_reads_along() {
  for terminate in [false, true] {
    let host = hosts().into_iter().find(|host| host.goes_on == SCHEDULER).expect("one has no threads");
    let (system, store, steps) = host.start_read();
    end(system, terminate);
    let dropped = arrives(&steps, "the drop of the read");
    assert_eq!((dropped.what, dropped.thread), ("drop", thread_name()), "terminated first: {terminate}");

    let waker = answer_in(&store);
    in_store(move || waker.wake());
    assert_eq!(steps.recv_timeout(limit()).err(), Some(RecvTimeoutError::Disconnected), "the read is gone");
  }
}

/// A step of a Scala `Future` fails when its dispatcher refuses it twice
/// (`Dispatcher.scala:103-118`). The store learns nothing of it.
#[test]
fn a_store_wakes_a_read_whose_dispatcher_refuses() {
  let pool = FullPool::default();
  let refusing = on_threads().with_executor(POOL, Arc::new(pool.clone()), Throughput::new(5));
  let (name, setup) = ("StoreWakesRefused", with_threads(refusing));
  let host = Host { name, setup, actor: Some(POOL), goes_on: INTERNAL_DISPATCHER_ID, ends: INTERNAL_DISPATCHER_ID };
  let (_system, store, steps) = host.start_read();
  pool.refuses.store(true, Ordering::SeqCst);
  let waker = answer_in(&store);
  in_store(move || waker.wake());
  expect_steps(&steps, &["drop", "failure"], &host.threads(host.ends));
  // The end of the system waits for each of its actors.
  pool.refuses.store(false, Ordering::SeqCst);
}

/// Pipes the outcome of its read to itself, and notes where the answer arrives.
struct Piper {
  read: Option<Read>,
  steps: Steps,
  dispatcher: Arc<dyn TaskExecutor>,
}

impl Actor for Piper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let (myself, mut read) = (context.self_ref(), self.read.take().expect("one start"));
    let read = poll_fn(move |context| Pin::new(&mut read).poll(context).map(Ok::<_, TimeoutException>));
    pipe_to(read, &myself, myself.no_sender(), Arc::clone(&self.dispatcher));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.steps.note(if message.is::<u32>() { "answer" } else { "failure" });
    Ok(())
  }
}

/// An actor may pipe on another dispatcher than its own, so that a result does not wait
/// behind it (`SplitBrainResolver.scala:379-388`).
#[test]
fn a_pipe_runs_on_the_dispatcher_it_is_given() {
  let mut system = system("PipeOnInternal", on_threads());
  let internal = system.dispatcher_execution_context(INTERNAL_DISPATCHER_ID).expect("each system has one");
  let store = Store::default();
  let (steps, stepped) = channel();
  let read = Mutex::new(Some(Read { store: store.clone(), steps: Steps(steps.clone()) }));
  let steps = Steps(steps);
  let _piper = system.actor_of(Props::new(move || {
    let read = read.lock().unwrap().take();
    Piper { read, steps: steps.clone(), dispatcher: Arc::clone(&internal) }
  }));
  expect_steps(&stepped, &["poll"], "PipeOnInternal-pekko.actor.default-dispatcher-");
  let waker = answer_in(&store);
  in_store(move || waker.wake());
  expect_steps(&stepped, &["poll", "drop"], "PipeOnInternal-pekko.actor.internal-dispatcher-");
  expect_steps(&stepped, &["answer"], "PipeOnInternal-pekko.actor.default-dispatcher-");
}

/// A Scala `Future` whose body throws has failed, and the exception arrives.
#[test]
fn a_pipe_sends_the_panic_of_its_future_as_a_failure() {
  let mut system = system("PipePanic", on_threads());
  let (send, received) = channel();
  let props = Props::new(move || Receiving(send.clone()));
  let recipient = system.actor_of(props);
  let broken = async { panic!("the read broke") };
  let dispatcher = system.execution_context();
  pipe_to::<u32, TimeoutException>(broken, &recipient, recipient.no_sender(), dispatcher);
  assert_eq!(arrives(&received, "the failure"), "the read broke");
}

/// Reports the text of each failure it gets.
struct Receiving(Sender<String>);

impl Actor for Receiving {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let failure = message.downcast_ref::<Status>().and_then(Status::cause).map(ToString::to_string);
    self.0.send(failure.unwrap_or_default()).ok();
    Ok(())
  }
}
