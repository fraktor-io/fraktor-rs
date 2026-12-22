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

//! What `std_threaded_setup` gives a system (#2321).
//!
//! A case drives the system only where it says so. Every other wait is on a
//! channel or on the end of the system, which show that nobody has to.

use std::{
  collections::BTreeSet,
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Condvar, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_threaded_setup, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const REPORTS: &str = "reports";

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

fn system(name: &str, setup: ActorSystemSetup) -> ActorSystem {
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn end(system: &ActorSystem) {
  system.terminate();
  system.when_terminated().await_result(limit()).expect("the system ends normally");
}

/// Keeps the threads that come to it until it is open.
#[derive(Default)]
struct Gate {
  open: Mutex<bool>,
  opened: Condvar,
}

impl Gate {
  fn open(&self) {
    *self.open.lock().unwrap() = true;
    self.opened.notify_all();
  }

  fn pass(&self) {
    let open = self.open.lock().unwrap();
    drop(self.opened.wait_timeout_while(open, limit(), |open| !*open).unwrap());
  }
}

/// Reports the thread a message is handled on, and then waits at the gate.
struct Reporter {
  threads: Sender<String>,
  gate: Arc<Gate>,
}

impl Actor for Reporter {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.threads.send(thread::current().name().unwrap_or_default().to_owned()).expect("the test listens");
    self.gate.pass();
    Ok(())
  }
}

/// Props of actors that report to the receiver and wait at the gate.
fn reporters(gate: &Arc<Gate>) -> (Props, Receiver<String>) {
  let (threads, reported) = channel();
  let gate = Arc::clone(gate);
  (Props::new(move || Reporter { threads: threads.clone(), gate: Arc::clone(&gate) }), reported)
}

/// Starts an actor that never waits, on `dispatcher` or on the default one.
fn reporter(system: &mut ActorSystem, dispatcher: Option<&str>) -> (ActorRef, Receiver<String>) {
  let gate = Arc::new(Gate::default());
  gate.open();
  let (props, reported) = reporters(&gate);
  let props = match dispatcher {
    | Some(id) => props.with_dispatcher(id),
    | None => props,
  };
  (system.actor_of(props), reported)
}

fn thread_names(system: &str, dispatcher: &str, count: usize) -> BTreeSet<String> {
  (1..=count).map(|thread| format!("{system}-{dispatcher}-{thread}")).collect()
}

#[test]
fn default_actors_run_at_once_on_the_threads_pekko_starts() {
  let mut system = system("ThreadedCount", std_threaded_setup());
  let count = ForkJoinExecutorFactory::default_dispatcher().threads().get();
  let gate = Arc::new(Gate::default());
  let (props, reported) = reporters(&gate);
  for _ in 0..count {
    system.actor_of(props.clone()).tell("run", system.dead_letters());
  }

  // Each actor keeps its thread, so the last report needs the last thread.
  let names: BTreeSet<_> =
    (0..count).map(|_| reported.recv_timeout(limit()).expect("each actor has a thread of its own")).collect();
  gate.open();

  assert_eq!(names, thread_names("ThreadedCount", DEFAULT_DISPATCHER_ID, count));
  end(&system);
}

#[test]
fn the_default_dispatcher_has_the_throughput_of_pekko() {
  let system = system("ThreadedThroughput", std_threaded_setup());
  let dispatcher = system.lookup_dispatcher(DEFAULT_DISPATCHER_ID).expect("the default dispatcher");
  assert_eq!(dispatcher.throughput(), Throughput::new(5));
  end(&system);
}

/// Terminates its system once a timer it starts goes off.
struct EndsByTimer;

impl Actor for EndsByTimer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "start" {
      let own = context.self_ref();
      let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(10));
      let executor = context.default_task_executor();
      context
        .system()
        .scheduler()
        .schedule_once_message(delay, own.clone(), Message::new("end"), own, executor)
        .expect("the wheel accepts the timer");
    } else if message == "end" {
      context.system().terminate();
    }
    Ok(())
  }
}

#[test]
fn messages_timers_and_the_end_need_nobody_to_drive_the_system() {
  let mut system = system("ThreadedEnd", std_threaded_setup());
  system.actor_of(Props::new(|| EndsByTimer)).tell("start", system.dead_letters());
  system.when_terminated().await_result(limit()).expect("the system ends normally");
}

#[test]
fn other_dispatchers_added_later_replace_the_registration() {
  let mut system = system("ThreadedReplaced", std_threaded_setup().with_setup(Dispatchers::with_defaults()));
  let (actor, reported) = reporter(&mut system, None);
  actor.tell("run", system.dead_letters());

  // Drives the system, as a user without the setup does.
  system.run_until_idle();
  let own = thread::current().name().unwrap_or_default().to_owned();
  assert_eq!(reported.try_recv(), Ok(own), "the actor is back on the thread that drives the system");
}

#[test]
fn dispatchers_extended_from_the_setup_keep_the_registration() {
  let setup = std_threaded_setup();
  let dispatchers = setup.get::<Dispatchers>().cloned().expect("the setup holds dispatchers");
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
  let mut system =
    system("ThreadedExtended", setup.with_setup(dispatchers.with_executor(REPORTS, pool, Throughput::new(1))));
  let (default_actor, default_reported) = reporter(&mut system, None);
  let (named_actor, named_reported) = reporter(&mut system, Some(REPORTS));
  default_actor.tell("run", system.dead_letters());
  named_actor.tell("run", system.dead_letters());

  let count = ForkJoinExecutorFactory::default_dispatcher().threads().get();
  let default_thread = default_reported.recv_timeout(limit()).expect("the default actor runs");
  let named_thread = named_reported.recv_timeout(limit()).expect("the named actor runs");
  assert!(thread_names("ThreadedExtended", DEFAULT_DISPATCHER_ID, count).contains(&default_thread), "{default_thread}");
  assert_eq!(named_thread, format!("ThreadedExtended-{REPORTS}-1"));
  end(&system);
}
