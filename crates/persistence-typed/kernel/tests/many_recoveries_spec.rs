// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `ManyRecoveriesSpec.scala:31-102` over the in-memory journal. The persistent actors run on the
//! five threads of the default dispatcher.

use std::{
  collections::BTreeSet,
  sync::{Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings, FixedPoolSize},
  DispatcherExecutor, DispatcherExecutorFactory,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use fraktor_persistence_typed_domain::identity::PersistenceId;
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `fixed-pool-size` of the default dispatcher.
const THREADS: usize = 5;
/// `max-concurrent-recoveries`, which leaves two threads free.
const RECOVERIES: usize = 3;
const ACTORS: usize = 100;

#[derive(Clone)]
struct Command(&'static str);

/// The text of `Evt`. The in-memory journal serializes each event, which works for a text without a binding.
type Event = String;

/// `TestLatch` as the event handlers wait for it, on the threads that recover. The latch of the test kit
/// lets only the thread of the test wait.
#[derive(Clone, Default)]
struct Latch(Arc<(Mutex<bool>, Condvar)>);

impl Latch {
  fn open(&self) {
    *self.0 .0.lock().unwrap() = true;
    self.0 .1.notify_all();
  }

  /// `Await.ready(latch, 10.seconds)`.
  fn ready(&self) {
    let (is_open, opened) = &*self.0;
    let limit = dilated(Duration::from_secs(10));
    let (guard, wait) = opened.wait_timeout_while(is_open.lock().unwrap(), limit, |is_open| !*is_open).unwrap();
    drop(guard);
    assert!(!wait.timed_out(), "the latch did not open within {limit:?}");
  }
}

/// The `default-dispatcher` section of `ManyRecoveriesSpec.scala:62-68`.
struct FixedPool(Arc<dyn DispatcherExecutorFactory>);

impl DispatcherExecutorFactory for FixedPool {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let settings = ExecutorSettings::empty()
      .with_executor(ExecutorKind::ThreadPool)
      .with_fixed_pool_size(FixedPoolSize::Threads(THREADS));
    self.0.create_with_settings(name, &settings)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.0.create_pinned(name)
  }
}

/// `ManyRecoveriesSpec.scala:37-49`.
fn persistent_behavior(name: &str, probe: &ActorRef<String>, latch: Option<Latch>) -> Behavior<Command> {
  let id = PersistenceId::of_unique_id(name).expect("an identifier");
  let (name, probe) = (name.to_owned(), probe.clone());
  EventSourcedBehavior::new(
    id,
    (),
    move |(), Command(letter)| {
      let (answer, probe) = (format!("{name}-{letter}"), probe.clone());
      Effect::persist(Event::from(*letter)).then_run(move |()| probe.tell(answer))
    },
    move |(), _: &Event| {
      if let Some(latch) = &latch {
        latch.ready();
      }
    },
  )
  .into_behavior()
}

/// `ManyRecoveriesSpec.scala:51-56`.
fn forward_behavior(sender: &ActorRef<String>) -> Behavior<usize> {
  let sender = sender.clone();
  Behaviors::receive_message(move |value: usize| {
    sender.tell(value.to_string());
    Behaviors::same()
  })
}

fn test_kit() -> ActorTestKit {
  let journal = InMemoryJournal::new();
  let journal = PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    Ok(AsyncWriteJournal::props(move || journal.clone()))
  });
  let persistence = PersistenceSetup::new()
    .with_plugin("inmem", journal)
    .with_default_journal("inmem")
    .with_max_concurrent_recoveries(RECOVERIES);
  let threads = ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let pool = Arc::new(FixedPool(threads));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)))
    .with_setup(persistence);
  ActorTestKit::with_setup("ManyRecoveriesSpec", setup)
}

/// `ManyRecoveriesSpec.scala:76-100`.
#[test]
fn be_able_to_recover_without_overloading() {
  let kit = test_kit();
  let probe = kit.create_test_probe();
  for n in 1..=ACTORS {
    let name = format!("a{n}");
    kit.spawn_named(persistent_behavior(&name, probe.actor_ref(), None), &name).tell(Command("A"));
    probe.expect_message(format!("a{n}-A"));
  }

  // This would block all threads without a limit on the recoveries.
  let latch = Latch::default();
  for n in 1..=ACTORS {
    kit.spawn(persistent_behavior(&format!("a{n}"), probe.actor_ref(), Some(latch.clone()))).tell(Command("B"));
  }
  // The two threads that no recovery blocks still run other actors.
  for n in 1..=10 {
    kit.spawn(forward_behavior(probe.actor_ref())).tell(n);
    probe.expect_message(n.to_string());
  }

  latch.open();

  let answers: BTreeSet<String> = (1..=ACTORS).map(|_| probe.receive_message()).collect();
  assert_eq!(answers, (1..=ACTORS).map(|n| format!("a{n}-B")).collect());
}
