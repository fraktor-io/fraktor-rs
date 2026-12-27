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

//! A handler that fails: Pekko's `ActorCell.invoke` reports the failure to the
//! parent and books the receive timeout again in its `finally`
//! (`ActorCell.scala:567-585`).
//!
//! The platform sees both. The report hands a task to the dispatcher of the
//! parent, and the booking asks the boundary for the signal of a caller that
//! waits. Nothing here runs on a thread of its own: the test runs every task
//! itself.

use std::boxed::Box;
use std::mem;
use std::result::Result;
use std::sync::{Arc as StdArc, Mutex};
use std::time::Duration;
use std::vec::Vec;

use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
};

use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput};
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
  FailureReported,
  TimeoutBooked,
}

#[derive(Default)]
struct Observations {
  tasks: Vec<Runnable>,
  /// Set while the message that fails is handled and until the test reads it.
  events: Option<Vec<Event>>,
}

#[derive(Clone, Default)]
struct Platform(StdArc<Mutex<Observations>>);

impl Platform {
  fn with<R>(&self, change: impl FnOnce(&mut Observations) -> R) -> R {
    change(&mut self.0.lock().expect("lock the platform"))
  }

  fn note(&self, event: Event) {
    self.with(|seen| {
      if let Some(events) = &mut seen.events {
        events.push(event);
      }
    });
  }

  fn run_tasks(&self) {
    loop {
      let tasks = self.with(|seen| mem::take(&mut seen.tasks));
      if tasks.is_empty() {
        return;
      }
      tasks.into_iter().for_each(Runnable::run);
    }
  }
}

#[derive(Clone)]
struct TestExecutor {
  platform: Platform,
  of_parent: bool,
}

impl DispatcherExecutor for TestExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.of_parent {
      self.platform.note(Event::FailureReported);
    }
    self.platform.with(|seen| seen.tasks.push(task));
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for TestExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

impl WakeSignal for Platform {
  fn notify(&self) {}

  fn wait(&self, _max: Duration) -> bool {
    true
  }
}

impl WakeSignalFactory for Platform {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(self.clone())
  }
}

/// Never runs the scheduler's thread, so that no deadline is looked at.
struct HeldThreads;

impl ThreadSpawner for HeldThreads {
  fn spawn(&self, _name: &str, _body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    Ok(())
  }
}

struct StillBoundary {
  channel: ChannelBoundary,
  platform: Platform,
}

impl ShardBoundary for StillBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(HeldThreads))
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

  /// The scheduler asks for this signal in every scheduling call.
  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.platform.note(Event::TimeoutBooked);
    None
  }

  fn close(&self) {
    self.channel.close();
  }
}

/// Sets a receive timeout, and fails on every message.
struct Failing(Platform);

impl Actor for Failing {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_secs(1)));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    // An earlier deadline than the booked one books a look of its own.
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(500)));
    self.0.with(|seen| seen.events = Some(Vec::new()));
    Err(ActorError::message("fail"))
  }
}

/// Starts a [`Failing`] child and passes it every message.
struct Parent(Platform);

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let platform = self.0.clone();
    let props = Props::new(move || Failing(platform.clone())).with_dispatcher("child");
    let child = context.actor_of(props, "child").expect("start the child");
    child.tell("fail", context.self_ref());
    Ok(())
  }
}

#[test]
fn a_failed_handler_reports_the_failure_before_it_books_the_receive_timeout() {
  let platform = Platform::default();
  let executor = |of_parent| Arc::new(TestExecutor { platform: platform.clone(), of_parent });
  let dispatchers = Dispatchers::with_defaults()
    .with_executor("parent", executor(true), Throughput::new(5))
    .with_executor("child", executor(false), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(platform.clone())))
    .with_setup(dispatchers);
  let boundary = StillBoundary { channel: ChannelBoundary::new(), platform: platform.clone() };
  let mut system = ActorSystem::with_setup("FailureOrder", Arc::new(boundary), setup);
  let own = platform.clone();
  let parent = system.actor_of(Props::new(move || Parent(own.clone())).with_dispatcher("parent"));
  system.run_until_idle();
  platform.run_tasks();
  parent.tell("start", system.dead_letters());
  platform.run_tasks();

  let events = platform.with(|seen| seen.events.take()).expect("the child handled the message");
  assert_eq!(events, [Event::FailureReported, Event::TimeoutBooked]);
  // `TestExecutor` only runs tasks when `platform.run_tasks()` is called.
  system.executor_for_test().force_release();
}
