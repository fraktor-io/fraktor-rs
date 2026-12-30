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

//! Real systems on Tokio and on threads of their own that take the steps of
//! `unattended_progress_boundary.qnt`.
//! Nothing here drives a system: it tells, asks, and waits for what the actors note.

use std::fmt;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

#[cfg(feature = "tokio")]
use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary, StdRuntimeSetup};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
#[cfg(feature = "tokio")]
use fraktor_actor_adaptor_tokio::dispatcher::TokioDispatcherExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::termination::TerminationFuture;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, Setup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::INTERNAL_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::ThreadSpawner;
use fraktor_actor_port::{DispatcherExecutorFactory, WakeSignal};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;
#[cfg(feature = "tokio")]
use tokio::runtime::{Builder, Runtime};

/// How long an actor waits for a message, and an ask for its answer.
const SHORT: Duration = Duration::from_millis(5);

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
#[expect(clippy::enum_variant_names, reason = "the spec names them so")]
pub enum Workers {
  CurrentThread,
  OneWorker,
  FourWorkers,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub enum Ender {
  Outside,
  InReceive,
}

impl Workers {
  #[cfg(feature = "tokio")]
  fn runtime(self) -> Runtime {
    match self {
      | Self::CurrentThread => Builder::new_current_thread().build(),
      | Self::OneWorker => Builder::new_multi_thread().worker_threads(1).build(),
      | Self::FourWorkers => Builder::new_multi_thread().worker_threads(4).build(),
    }
    .expect("a runtime")
  }
}

/// Whose threads run the system.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Home {
  /// The runtime that the walk picks.
  #[cfg(feature = "tokio")]
  Tokio,
  /// Threads of the system itself. No walk names a number of these, so the pick says nothing.
  Std,
}

impl Home {
  pub const ALL: &[Self] = &[
    #[cfg(feature = "tokio")]
    Self::Tokio,
    Self::Std,
  ];
}

/// Which system a replay starts on a home, and how long it waits for one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subject {
  /// The system of the runtime setup of the product.
  Product(Home),
  /// A system on a boundary of the test that answers so to `runs_default_dispatcher`.
  RunsDefaultDispatcher(Home, bool),
}

impl Subject {
  /// Far less than what a caller would wait. A flawed system misses every wait for good, so it gets little time.
  fn limit(self) -> Duration {
    dilated(match self {
      | Self::RunsDefaultDispatcher(_, false) => Duration::from_millis(20),
      | _ => Duration::from_secs(20),
    })
  }

  /// The setup that brings the runtime, with what has to outlive the system.
  fn setup(
    self,
    #[cfg_attr(not(feature = "tokio"), expect(unused_variables))] workers: Workers,
  ) -> (ActorSystemSetup, Option<Host>) {
    match self {
      #[cfg(feature = "tokio")]
      | Self::Product(Home::Tokio) => {
        let runtime = workers.runtime();
        (TokioRuntimeSetup::new(runtime.handle().clone()).into(), Some(runtime))
      },
      | Self::Product(Home::Std) => (StdRuntimeSetup.into(), None),
      | Self::RunsDefaultDispatcher(home, runs) => {
        let (pool, host): (Arc<dyn DispatcherExecutorFactory>, _) = match home {
          #[cfg(feature = "tokio")]
          | Home::Tokio => {
            let runtime = workers.runtime();
            (Arc::new(TokioDispatcherExecutorFactory::for_default_dispatcher(runtime.handle())), Some(runtime))
          },
          | Home::Std => (Arc::new(ForkJoinExecutorFactory::default_dispatcher()), None),
        };
        // The start waits for its loggers, so they stay off the dispatcher in question.
        let loggers = LoggersSetup::defaults().with_loggers_dispatcher(INTERNAL_DISPATCHER_ID);
        (OnTestBoundary { pool, runs }.and(loggers), host)
      },
    }
  }
}

/// The Tokio runtime that a system runs on.
#[cfg(feature = "tokio")]
type Host = Runtime;
/// Nothing outlives a system here.
#[cfg(not(feature = "tokio"))]
type Host = ();

struct OnTestBoundary {
  pool: Arc<dyn DispatcherExecutorFactory>,
  runs: bool,
}

impl fmt::Debug for OnTestBoundary {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("OnTestBoundary").field("runs", &self.runs).finish_non_exhaustive()
  }
}

impl RuntimeSource for OnTestBoundary {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    let boundary = TestBoundary { channel: ChannelBoundary::new(), pool: Arc::clone(&self.pool), runs: self.runs };
    let setup = setup.with_setup(std_dispatcher_prerequisites());
    Ok(PreparedBoundary::new(Arc::new(boundary), setup).running_itself())
  }
}

impl Setup for OnTestBoundary {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

/// Offers `pool` for the default dispatcher, and may refuse to run it there.
struct TestBoundary {
  channel: ChannelBoundary,
  pool: Arc<dyn DispatcherExecutorFactory>,
  runs: bool,
}

impl ShardBoundary for TestBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.channel.failure_catcher()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.channel.thread_spawner()
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    Some(Arc::clone(&self.pool))
  }

  fn runs_default_dispatcher(&self) -> bool {
    self.runs
  }

  fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.channel.internal_dispatcher_executor_factory()
  }

  fn blocking_io_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.channel.blocking_io_dispatcher_executor_factory()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.channel.monotonic_time()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.channel.wake_signal()
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

/// What the actors, the asks and the callbacks have noted.
#[derive(Default)]
struct Notes {
  started: AtomicI64,
  handled: AtomicI64,
  receive_timeouts: AtomicI64,
  ask_timeouts: AtomicI64,
  stopped: AtomicI64,
  ran: Mutex<Vec<i64>>,
}

/// What a test has seen of a system.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Work {
  pub started: i64,
  pub handled: i64,
  pub receive_timeouts: i64,
  pub ask_timeouts: i64,
}

impl Notes {
  fn work(&self) -> Work {
    Work {
      started: self.started.load(Ordering::SeqCst),
      handled: self.handled.load(Ordering::SeqCst),
      receive_timeouts: self.receive_timeouts.load(Ordering::SeqCst),
      ask_timeouts: self.ask_timeouts.load(Ordering::SeqCst),
    }
  }
}

/// Goes through this many new actors, each one a child of the last.
struct Hops(i64);
/// Gets no answer.
struct Question;
/// Lets the actor end its system.
struct End;

struct Worker {
  notes: Arc<Notes>,
  receive_timeout: bool,
}

impl Worker {
  fn props(notes: &Arc<Notes>, receive_timeout: bool) -> Props {
    let notes = Arc::clone(notes);
    Props::new(move || Self { notes: Arc::clone(&notes), receive_timeout })
  }
}

impl Actor for Worker {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.notes.started.fetch_add(1, Ordering::SeqCst);
    if self.receive_timeout {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(dilated(SHORT)));
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      self.notes.receive_timeouts.fetch_add(1, Ordering::SeqCst);
      return Ok(());
    }
    if let Some(Hops(left @ 1..)) = message.downcast_ref::<Hops>() {
      let next = context.actor_of_anonymous(Self::props(&self.notes, false));
      context.tell(&next, Hops(left - 1));
    }
    self.notes.handled.fetch_add(1, Ordering::SeqCst);
    if message.is::<End>() {
      context.system().terminate();
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.notes.stopped.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A system that nobody drives, with the runtime that it runs on.
pub struct UnattendedSystem {
  // The system goes before its host.
  system: ActorSystem,
  worker: ActorRef,
  end: TerminationFuture,
  notes: Arc<Notes>,
  /// What the system was given to do.
  given: Work,
  registered: i64,
  /// What the last wait found.
  pub seen: Work,
  limit: Duration,
  _host: Option<Host>,
}

impl UnattendedSystem {
  pub fn start(subject: Subject, workers: Workers) -> Self {
    let (setup, host) = subject.setup(workers);
    let mut system = ActorSystem::create_with_setup("Unattended", setup).expect("the system starts");
    let notes = Arc::default();
    Self {
      worker: system.actor_of(Worker::props(&notes, false)),
      end: system.when_terminated(),
      system,
      notes,
      given: Work { started: 1, ..Work::default() },
      registered: 0,
      seen: Work::default(),
      limit: subject.limit(),
      _host: host,
    }
  }

  pub fn tell(&mut self, hops: i64) {
    self.given.started += hops;
    self.given.handled += 1 + hops;
    self.worker.tell(Hops(hops), self.system.dead_letters());
  }

  pub fn arm_receive_timeout(&mut self) {
    self.given.started += 1;
    self.given.receive_timeouts += 1;
    drop(self.system.actor_of(Worker::props(&self.notes, true)));
  }

  pub fn ask_silent_actor(&mut self) {
    self.given.handled += 1;
    self.given.ask_timeouts += 1;
    let notes = Arc::clone(&self.notes);
    self.worker.ask_with_timeout(Question, Timeout::new(dilated(SHORT))).on_complete(move |outcome| {
      assert!(outcome.is_err(), "nobody answers");
      notes.ask_timeouts.fetch_add(1, Ordering::SeqCst);
    });
  }

  pub fn register(&mut self) {
    self.registered += 1;
    let (notes, number) = (Arc::clone(&self.notes), self.registered);
    let note = move || notes.ran.lock().expect("the callbacks run one by one").push(number);
    self.system.register_on_termination(note).expect("the system is running");
  }

  /// Waits until the system has done all that it was given.
  pub fn await_work(&mut self) {
    self.wait_until(|this| {
      let done = this.notes.work();
      done.started >= this.given.started
        && done.handled >= this.given.handled
        && done.receive_timeouts >= this.given.receive_timeouts
        && done.ask_timeouts >= this.given.ask_timeouts
    });
    self.seen = self.notes.work();
  }

  pub fn terminate(&mut self, ender: Ender) {
    match ender {
      | Ender::Outside => drop(self.system.terminate()),
      | Ender::InReceive => {
        self.given.handled += 1;
        self.worker.tell(End, self.system.dead_letters());
      },
    }
  }

  pub fn await_end(&mut self) {
    self.wait_until(|this| this.end.is_completed());
    self.seen = self.notes.work();
  }

  pub const fn end(&self) -> &TerminationFuture {
    &self.end
  }

  pub fn stopped(&self) -> i64 {
    self.notes.stopped.load(Ordering::SeqCst)
  }

  /// The callbacks that have run, in their order.
  pub fn ran(&self) -> Vec<i64> {
    self.notes.ran.lock().expect("the callbacks run one by one").clone()
  }

  /// Sleeps until `holds`. What has not come by the limit shows in the compared fields.
  fn wait_until(&self, holds: impl Fn(&Self) -> bool) {
    let deadline = Instant::now() + self.limit;
    while !holds(self) && Instant::now() < deadline {
      thread::sleep(dilated(Duration::from_micros(200)));
    }
  }
}
