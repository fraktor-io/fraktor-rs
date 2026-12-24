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

use std::error::Error;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerError, CircuitBreakerSettings,
};
use fraktor_actor_kernel::kernel::pattern::detached::DetachedFuture;
use fraktor_actor_kernel::kernel::routing::TimeoutException;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const POOL: &str = "plugin-dispatcher";
const PINNED: &str = "pinned-dispatcher";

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
