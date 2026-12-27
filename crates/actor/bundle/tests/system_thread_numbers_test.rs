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

//! The executors of one actor system count their threads together, with the
//! counter of `ActorSystem::thread_factory` (`ThreadPoolBuilder.scala:235-253`,
//! `AbstractDispatcher.scala:517-520`, `ActorSystem.scala:926-927`).

use std::{
  collections::BTreeSet,
  num::NonZeroUsize,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  affinity_pool::{AffinityPoolConfig, AffinityPoolExecutorFactory},
  condvar::CondvarSignalFactory,
  thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory},
};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem, scheduler::TaskExecutor, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  dispatch::{
    DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const LIMIT: Duration = Duration::from_secs(10);
const THREADS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// Where the threads of a test say their names.
struct Names {
  says: Sender<String>,
  said: Receiver<String>,
}

impl Names {
  fn new() -> Self {
    let (says, said) = channel();
    Self { says, said }
  }

  /// A task that says the name of its thread.
  fn task(&self) -> Box<dyn FnOnce() + Send> {
    let says = self.says.clone();
    Box::new(move || says.send(thread::current().name().unwrap_or_default().to_owned()).unwrap())
  }

  fn next(&self) -> String {
    self.said.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).expect("the task runs")
  }

  fn on(&self, context: &Arc<dyn TaskExecutor>) -> String {
    context.execute(self.task()).expect("the executor takes the task");
    self.next()
  }
}

struct SaysItsThread(Arc<Mutex<Sender<String>>>);

impl Actor for SaysItsThread {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().send(thread::current().name().unwrap_or_default().to_owned()).unwrap();
    Ok(())
  }
}

fn number(thread: &str) -> usize {
  thread.rsplit_once('-').and_then(|(_, number)| number.parse().ok()).expect("the name ends in a number")
}

#[test]
fn the_executors_of_a_system_count_their_threads_together() {
  let throughput = Throughput::new(5);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor("pool", Arc::new(ThreadPoolExecutorFactory::new(THREADS)), throughput)
    .with_executor("fork", Arc::new(ForkJoinExecutorFactory::new(THREADS)), throughput)
    .with_executor("affinity", Arc::new(AffinityPoolExecutorFactory::new(AffinityPoolConfig::new(THREADS))), throughput)
    .with_pinned("pinned", Arc::new(ForkJoinExecutorFactory::new(THREADS)));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("sys", Arc::new(ChannelBoundary::new()), setup);
  let names = Names::new();

  let mut threads: Vec<String> =
    ["pool", "fork", "affinity", "pinned", INTERNAL_DISPATCHER_ID, DEFAULT_BLOCKING_IO_DISPATCHER_ID]
      .into_iter()
      .map(|id| {
        let context = system.dispatcher_execution_context(id).expect("the dispatcher runs tasks");
        let thread = names.on(&context);
        assert!(thread.starts_with(&format!("sys-{id}-")), "{thread} is no thread of {id}");
        thread
      })
      .collect();
  let says = Arc::new(Mutex::new(names.says.clone()));
  let actor = system.actor_of(Props::new(move || SaysItsThread(Arc::clone(&says))).with_dispatcher("pinned"));
  actor.tell("say it", system.dead_letters());
  threads.push(names.next());
  system.thread_factory().new_thread(names.task()).start().expect("the platform has threads");
  threads.push(names.next());

  let numbers: BTreeSet<usize> = threads.iter().map(|thread| number(thread)).collect();
  assert_eq!(numbers.len(), threads.len(), "two threads have the same number: {threads:?}");
  assert_eq!(numbers.last(), threads.last().map(|thread| number(thread)).as_ref(), "the last thread: {threads:?}");
  system.terminate();
}

// A system without dispatchers of its own makes the executor of its execution
// context elsewhere.
#[test]
fn the_execution_context_of_a_plain_system_goes_on_counting() {
  let system = ActorSystem::new("sys", Arc::new(ChannelBoundary::new()));
  let names = Names::new();
  system.thread_factory().new_thread(names.task()).start().expect("the platform has threads");
  let before = number(&names.next());

  let thread = names.on(&system.execution_context());

  assert_eq!(number(&thread), before + 1, "{thread} does not go on from {before}");
}

#[test]
fn another_system_counts_for_itself() {
  let threads = [(); 2].map(|()| {
    let system = ActorSystem::new("sys", Arc::new(ChannelBoundary::new()));
    Names::new().on(&system.execution_context())
  });

  assert_eq!(threads[0], threads[1]);
}
