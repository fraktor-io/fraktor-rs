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

//! The default dispatcher that `TokioRuntimeSetup` gives a system (#2298).
//!
//! `pekko.actor.default-dispatcher` runs its actors on a pool of threads
//! without any setting (`reference.conf:388-400, 478-486`).

use std::{
  collections::{BTreeSet, HashSet},
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, TokioRuntimeSetup};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem, dispatch_settings::DispatchSettings, setup::ActorSystemSetup, supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::executor::ExecutorSettings;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use tokio::{
  runtime::{Builder, Runtime},
  task::{self, Id},
  time::timeout,
};

const MESSAGES: usize = 20;
const NAMED_DISPATCHER: &str = "app.named-dispatcher";

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

fn runtime_with(workers: usize) -> Runtime {
  Builder::new_multi_thread().worker_threads(workers).enable_time().build().expect("a runtime")
}

/// Starts a system on `runtime` that nobody drives.
fn start(runtime: &Runtime, name: &str, setup: ActorSystemSetup) -> ActorSystem {
  let setup = setup.with_setup(TokioRuntimeSetup::new(runtime.handle().clone()));
  ActorSystem::create_with_setup(name, setup).expect("the system starts")
}

fn end(runtime: &Runtime, system: &ActorSystem) {
  let ended = runtime.block_on(async { timeout(limit(), system.terminate()).await });
  ended.expect("the system ends within the limit").expect("the system ends without a failure");
}

/// Tells its peer that it is inside `receive`, and waits there for the same from its peer.
struct Meets {
  entered: Sender<()>,
  peer: Arc<Mutex<Receiver<()>>>,
  met: Sender<bool>,
}

impl Actor for Meets {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.entered.send(()).expect("the peer listens");
    let met = self.peer.lock().expect("one actor waits here").recv_timeout(limit()).is_ok();
    self.met.send(met).expect("the test listens");
    Ok(())
  }
}

/// A runtime with `workers` threads of its own. One with 0 runs on the thread that is inside `block_on`.
fn runtime_of(workers: usize) -> Runtime {
  if workers == 0 {
    return Builder::new_current_thread().enable_time().build().expect("a runtime");
  }
  runtime_with(workers)
}

/// Waits off the runtime for `count` answers, while the runtime runs its tasks.
fn answers_of<T: Send + 'static>(runtime: &Runtime, answers: Receiver<T>, count: usize) -> Vec<T> {
  runtime.block_on(async move {
    let wait = move || (0..count).map_while(|_| answers.recv_timeout(limit() * 3).ok()).collect();
    task::spawn_blocking(wait).await.expect("the wait does not panic")
  })
}

#[test]
fn two_actors_are_inside_receive_at_the_same_time() {
  for workers in [0, 1, 2] {
    let runtime = runtime_of(workers);
    let (first_entered, first) = channel();
    let (second_entered, second) = channel();
    let (met, meetings) = channel();
    let peers = [(first_entered, second), (second_entered, first)];
    let mut system = start(&runtime, "TokioConcurrent", ActorSystemSetup::empty());
    let actors = peers.map(|(entered, peer)| {
      let (peer, met) = (Arc::new(Mutex::new(peer)), met.clone());
      system.actor_of(Props::new(move || Meets { entered: entered.clone(), peer: Arc::clone(&peer), met: met.clone() }))
    });

    actors.iter().for_each(|actor| actor.tell((), system.dead_letters()));

    // The actors wait for each other one after the other when only one of them runs at a time.
    let met = answers_of(&runtime, meetings, 2);
    end(&runtime, &system);
    assert_eq!(met, [true, true], "{workers} workers: each actor sees the other one inside receive");
  }
}

/// Spawns a task on the runtime of its thread, and lets that task answer.
struct SpawnsTask(Sender<()>);

impl Actor for SpawnsTask {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let answer = self.0.clone();
    drop(task::spawn(async move { answer.send(()) }));
    Ok(())
  }
}

#[test]
fn an_actor_spawns_tasks_on_the_runtime() {
  for workers in [0, 1, 2] {
    let runtime = runtime_of(workers);
    let (answer, answers) = channel();
    let mut system = start(&runtime, "TokioSpawns", ActorSystemSetup::empty());
    let actor = system.actor_of(Props::new(move || SpawnsTask(answer.clone())));
    (0..MESSAGES).for_each(|_| actor.tell((), system.dead_letters()));
    let answered = answers_of(&runtime, answers, MESSAGES).len();
    end(&runtime, &system);
    assert_eq!(answered, MESSAGES, "{workers} workers: the runtime runs what the actor spawns");
  }
}

/// Says that it has started, and which thread stops it.
struct StopsOn {
  started: Sender<()>,
  stopped: Sender<String>,
}

impl Actor for StopsOn {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.started.send(()).expect("the test listens");
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.send(thread::current().name().unwrap_or_default().to_string()).expect("the test listens");
    Ok(())
  }
}

/// The threads of its dispatchers, and not the one that drops the system, stop the actors, also when
/// their runtime is gone.
#[test]
fn the_actors_stop_when_the_runtime_ends_before_the_system() {
  for workers in [0, 1, 2] {
    let runtime = runtime_of(workers);
    let (stopped, stops) = channel();
    let (started, starts) = channel();
    let mut system = start(&runtime, "TokioEndsFirst", ActorSystemSetup::empty());
    for _ in 0..MESSAGES {
      let (started, stopped) = (started.clone(), stopped.clone());
      drop(system.actor_of(Props::new(move || StopsOn { started: started.clone(), stopped: stopped.clone() })));
    }
    (0..MESSAGES).for_each(|_| starts.recv_timeout(limit()).expect("each actor starts"));
    drop(runtime);
    drop(system);
    let threads: Vec<_> = (0..MESSAGES).map(|_| stops.recv_timeout(limit()).expect("each actor stops")).collect();
    assert!(stops.try_recv().is_err(), "{workers} workers: an actor stops once");
    if workers < 2 {
      let own = "TokioEndsFirst-pekko.actor.default-dispatcher-";
      assert!(threads.iter().all(|name| name.starts_with(own)), "{workers} workers: {threads:?}");
    }
  }
}

/// Stays inside `receive` until the test lets it go.
struct Blocks {
  entered: Sender<()>,
  release: Arc<Mutex<Receiver<()>>>,
}

impl Actor for Blocks {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.entered.send(()).expect("the test listens");
    self.release.lock().expect("one actor blocks").recv().expect("the test lets the actor go");
    Ok(())
  }
}

/// Answers with the name of its thread and the Tokio task that it runs in.
struct Answers(Sender<(String, Option<Id>)>);

impl Actor for Answers {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let name = thread::current().name().unwrap_or_default().to_string();
    self.0.send((name, task::try_id())).expect("the test listens");
    Ok(())
  }
}

#[test]
fn an_actor_goes_on_while_another_one_blocks_its_worker() {
  let runtime = runtime_with(2);
  let (entered, blocked) = channel();
  let (release, released) = channel();
  let released = Arc::new(Mutex::new(released));
  let (answer, answers) = channel();
  let mut system = start(&runtime, "TokioBlocked", ActorSystemSetup::empty());
  let blocking =
    system.actor_of(Props::new(move || Blocks { entered: entered.clone(), release: Arc::clone(&released) }));
  let answering = system.actor_of(Props::new(move || Answers(answer.clone())));

  blocking.tell((), system.dead_letters());
  blocked.recv_timeout(limit()).expect("the blocking actor starts");
  let answered = (0..MESSAGES)
    .take_while(|_| {
      answering.tell((), system.dead_letters());
      answers.recv_timeout(limit()).is_ok()
    })
    .count();
  release.send(()).expect("the blocking actor waits");
  end(&runtime, &system);
  assert_eq!(answered, MESSAGES, "the other actor answers each message while one blocks");
}

/// Where the messages to an actor of a dispatcher are handled.
struct Place {
  threads: BTreeSet<String>,
  tasks: HashSet<Option<Id>>,
  throughput: u32,
}

fn place_of(runtime: &Runtime, name: &str, setup: ActorSystemSetup, dispatcher: &str) -> Place {
  let (answer, answers) = channel();
  let mut system = start(runtime, name, setup);
  let actor = system.actor_of(Props::new(move || Answers(answer.clone())).with_dispatcher(dispatcher));
  let throughput = system.lookup_dispatcher(dispatcher).expect("a configured dispatcher").throughput().messages();
  let (threads, tasks) = (0..MESSAGES)
    .map(|_| {
      actor.tell((), system.dead_letters());
      answers.recv_timeout(limit()).expect("the actor answers")
    })
    .unzip();
  end(runtime, &system);
  Place { threads, tasks, throughput }
}

/// Each worker of an executor is one task for as long as it lives.
fn assert_on_workers(place: &Place, workers: usize, case: &str) {
  assert!(!place.tasks.contains(&None), "{case}: outside the runtime, on {:?}", place.threads);
  assert!(place.tasks.len() <= workers, "{case}: {} tasks for {workers} workers", place.tasks.len());
}

#[test]
fn the_default_dispatcher_runs_on_long_lived_workers_of_the_runtime() {
  let place = place_of(&runtime_with(2), "TokioDefault", ActorSystemSetup::empty(), DEFAULT_DISPATCHER_ID);
  assert_on_workers(&place, 2, "default");
  assert_eq!(place.throughput, 5);
}

// Dispatchers.scala:218-232
#[test]
fn the_settings_of_the_caller_apply_to_the_dispatchers_on_the_runtime() {
  let default = ExecutorSettings::empty().with_throughput(7).with_parallelism_min(2).with_parallelism_max(2);
  let named = ExecutorSettings::empty().with_parallelism_min(1).with_parallelism_max(1);
  let mut settings = DispatchSettings::new();
  settings.set_dispatcher_executor_settings(DEFAULT_DISPATCHER_ID, default);
  settings.set_dispatcher_executor_settings(NAMED_DISPATCHER, named);
  let in_settings = ActorSystemSetup::empty().with_setup(settings);
  let in_table = ActorSystemSetup::empty().with_setup(
    Dispatchers::with_defaults()
      .with_executor_settings(DEFAULT_DISPATCHER_ID, default)
      .with_executor_settings(NAMED_DISPATCHER, named),
  );
  for setup in [in_settings, in_table] {
    for (dispatcher, workers) in [(DEFAULT_DISPATCHER_ID, 2), (NAMED_DISPATCHER, 1)] {
      let place = place_of(&runtime_with(4), "TokioSettings", setup.clone(), dispatcher);
      assert_on_workers(&place, workers, dispatcher);
      assert_eq!(place.throughput, 7, "{dispatcher}");
    }
  }
}

#[test]
fn an_executor_of_the_caller_goes_ahead_of_the_runtime() {
  let threads = || Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
  let shared = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(3));
  let pinned = Dispatchers::with_defaults().with_pinned(DEFAULT_DISPATCHER_ID, threads());
  for (dispatchers, throughput) in [(shared, 3), (pinned, u32::MAX)] {
    let without = ActorSystemSetup::empty().with_setup(dispatchers);
    let with = without.clone().with_setup(std_dispatcher_prerequisites());
    for setup in [without, with] {
      let place = place_of(&runtime_with(2), "TokioOverride", setup, DEFAULT_DISPATCHER_ID);
      let prefix = "TokioOverride-pekko.actor.default-dispatcher-";
      assert!(place.threads.iter().all(|name| name.starts_with(prefix)), "{:?}", place.threads);
      assert_eq!(place.throughput, throughput);
    }
  }
}

#[test]
fn a_blocking_actor_leaves_the_only_worker_of_a_runtime_free() {
  let current_thread = Builder::new_current_thread().enable_time().build().expect("a runtime");
  for runtime in [current_thread, runtime_with(1)] {
    let (entered, blocked) = channel();
    let (release, released) = channel();
    let released = Arc::new(Mutex::new(released));
    let mut system = start(&runtime, "TokioOnlyWorker", ActorSystemSetup::empty());
    let actor =
      system.actor_of(Props::new(move || Blocks { entered: entered.clone(), release: Arc::clone(&released) }));

    // The current-thread runtime runs tasks only inside `block_on`.
    let (ran, runs) = channel();
    let free = runtime.block_on(async {
      actor.tell((), system.dead_letters());
      let blocked = task::spawn_blocking(move || blocked.recv_timeout(limit()));
      blocked.await.expect("the wait does not panic").expect("the actor starts");
      drop(task::spawn(async move { ran.send(()).expect("the test listens") }));
      task::spawn_blocking(move || runs.recv_timeout(limit()).is_ok()).await.expect("the wait does not panic")
    });
    release.send(()).expect("the actor waits");
    end(&runtime, &system);
    assert!(free, "the worker runs other tasks while the actor blocks");
  }
}
