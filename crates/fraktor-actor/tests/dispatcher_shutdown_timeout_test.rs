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

//! The shutdown schedule of a thread pool dispatcher on a running system
//! (#1513): a dispatcher left without actors stops its threads after its
//! `shutdown-timeout` and starts new ones for the next actor
//! (`AbstractDispatcher.scala:196-305`, `Dispatcher.scala:52-56`).

mod support {
  mod joined_threads_factory;

  pub(super) use joined_threads_factory::{JoinedThreadsFactory, THREADS};
}

use std::cell::RefCell;
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::thread_local;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::DispatcherExecutorFactory;
use fraktor_testkit::test_kit_extension::TestKitSettings;
use std::any::Any;
use support::{JoinedThreadsFactory, THREADS};

/// Keeps the message of every Error the system logs.
#[derive(Default)]
struct Errors {
  messages: Mutex<Vec<String>>,
}

impl EventSink for Errors {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.messages.lock().unwrap().push(event.message().expect("the event carries a message").to_string());
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

fn pooled_system(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Waits at most `max`, scaled by the time factor, for `condition` while the
/// pool runs independently.
fn await_cond(settings: &TestKitSettings, max: Duration, mut condition: impl FnMut() -> bool) -> bool {
  let deadline = Instant::now() + settings.dilated(max);
  loop {
    if condition() {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    thread::sleep(settings.dilated(Duration::from_millis(10)));
  }
}

/// Answers each message on the channel it was made with.
struct Echo {
  replies: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for Echo {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let name = thread::current().name().unwrap_or("").to_string();
    self.replies.lock().unwrap().send(name).unwrap();
    Ok(())
  }
}

fn echo(replies: &mpsc::Sender<String>) -> Props {
  let replies = Arc::new(Mutex::new(replies.clone()));
  Props::new(move || Echo { replies: Arc::clone(&replies) })
}

const POOL: &str = "myapp.shutdown-pool";

fn system_with_pool(name: &str, factory: &Arc<JoinedThreadsFactory>, shutdown_timeout: Duration) -> ActorSystem {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(JoinedThreadsFactory::default()), Throughput::new(5))
    .with_executor(POOL, Arc::clone(factory) as Arc<dyn DispatcherExecutorFactory>, Throughput::new(5))
    .with_shutdown_timeout(POOL, shutdown_timeout);
  pooled_system(name, dispatchers)
}

#[test]
fn the_channel_boundary_execution_context_stops_idle_threads_without_manual_driving() {
  thread_local! {
    static WORKER_LIFETIME: RefCell<Option<mpsc::Sender<()>>> = const { RefCell::new(None) };
  }

  let system = ActorSystem::new("BoundaryShutdownTimeout", Arc::new(ChannelBoundary::new()));
  let settings = TestKitSettings::from_system(&system);
  let (worker, lifetime) = mpsc::channel();
  system.execution_context().execute(Box::new(move || {
    worker.send(()).unwrap();
    WORKER_LIFETIME.with(|slot| {
      *slot.borrow_mut() = Some(worker);
    });
  }));

  lifetime.recv_timeout(settings.dilated(Duration::from_secs(5))).expect("the task ran on the boundary's executor");
  assert_eq!(
    lifetime.recv_timeout(settings.dilated(Duration::from_secs(5))),
    Err(mpsc::RecvTimeoutError::Disconnected),
    "the worker exits after the dispatcher becomes idle"
  );
}

/// A dispatcher left without actors stops its threads after its
/// `shutdown-timeout`, and starts new ones for the next actor
/// (`LazyExecutorServiceDelegate`).
#[test]
fn an_idle_dispatcher_stops_its_threads_after_its_shutdown_timeout_and_starts_again_for_a_new_actor() {
  let factory = Arc::new(JoinedThreadsFactory::default());
  let mut system = system_with_pool("ShutdownTimeout", &factory, Duration::from_millis(50));
  let scheduler = Arc::downgrade(&system.scheduler());
  let settings = TestKitSettings::from_system(&system);
  let errors = Arc::new(Errors::default());
  system.set_event_sink(Arc::clone(&errors) as Arc<dyn EventSink>);
  let prefix = format!("ShutdownTimeout-{POOL}");
  let (replies, replied) = mpsc::channel();

  let first = system.actor_of(echo(&replies).with_dispatcher(POOL));
  first.tell("hello", system.dead_letters());
  let name = replied.recv_timeout(settings.dilated(Duration::from_secs(10))).expect("the actor ran on the pool");
  assert!(name.starts_with(&prefix), "ran on {name:?}");
  first.tell(PoisonPill, system.dead_letters());
  assert!(
    await_cond(&settings, Duration::from_secs(5), || factory.running(&[&prefix]) == 0),
    "the idle dispatcher stops its threads"
  );

  let second = system.actor_of(echo(&replies).with_dispatcher(POOL));
  second.tell("hello again", system.dead_letters());
  let name = replied.recv_timeout(settings.dilated(Duration::from_secs(10))).expect("the new actor runs on the pool");
  assert!(name.starts_with(&prefix), "ran on {name:?}");
  assert_eq!(factory.running(&[&prefix]), THREADS, "the dispatcher made its executor again");
  assert!(errors.messages.lock().unwrap().is_empty(), "no refusal was reported: {:?}", errors.messages.lock().unwrap());
  system.close().expect("the system closes");
  drop(system);
  assert!(
    await_cond(&settings, Duration::from_secs(3), || scheduler.upgrade().is_none()),
    "the background driver releases the scheduler"
  );
}

/// An actor that comes before the `shutdown-timeout` passes keeps the
/// dispatcher's threads.
#[test]
fn an_actor_attaching_within_the_shutdown_timeout_keeps_the_threads() {
  let factory = Arc::new(JoinedThreadsFactory::default());
  let mut system = system_with_pool("ShutdownCancelled", &factory, Duration::from_secs(60));
  let settings = TestKitSettings::from_system(&system);
  let prefix = format!("ShutdownCancelled-{POOL}");
  let (replies, replied) = mpsc::channel();

  let first = system.actor_of(echo(&replies).with_dispatcher(POOL));
  first.tell("hello", system.dead_letters());
  replied.recv_timeout(settings.dilated(Duration::from_secs(10))).expect("the actor ran on the pool");
  first.tell(PoisonPill, system.dead_letters());
  assert!(await_cond(&settings, Duration::from_secs(5), || system.is_actor_terminated(&first)));
  let second = system.actor_of(echo(&replies).with_dispatcher(POOL));
  second.tell("hello again", system.dead_letters());
  replied.recv_timeout(settings.dilated(Duration::from_secs(10))).expect("the new actor runs on the pool");

  assert_eq!(factory.running(&[&prefix]), THREADS, "the same executor serves the next actor");
  system.close().expect("the system closes");
  assert!(
    await_cond(&settings, Duration::from_secs(3), || factory.running(&[&prefix]) == 0),
    "the system's end stops the threads"
  );
}

#[test]
fn a_shutdown_timeout_outside_the_scheduler_range_is_rejected_at_startup() {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(POOL, Arc::new(JoinedThreadsFactory::default()), Throughput::new(5))
    .with_shutdown_timeout(POOL, Duration::MAX);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);

  let error = ActorSystem::try_with_setup("ShutdownOutOfRange", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("the configured timeout exceeds the wheel's range");
  assert!(error.to_string().contains(POOL));
  assert!(error.to_string().contains("maximum delay"));
}
