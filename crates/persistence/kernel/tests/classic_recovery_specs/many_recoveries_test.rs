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

//! `persistence/src/test/scala/org/apache/pekko/persistence/ManyRecoveriesSpec.scala`.

use std::{
  collections::BTreeSet,
  sync::{Arc, Condvar, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError, Props},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings, FixedPoolSize},
  DispatcherExecutor, DispatcherExecutorFactory,
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_actors::echo_actor_props, test_kit::TestProbe};

use crate::fixture::{dilated, expect, inmem_setup, single_expect};

/// `fixed-pool-size` of the default dispatcher.
const THREADS: usize = 5;
/// `max-concurrent-recoveries`, which leaves two threads free.
const RECOVERIES: usize = 3;
const ACTORS: usize = 100;

struct Cmd(&'static str);

/// `TestLatch` as the actors wait for it, on the threads that recover. The latch of the test kit lets
/// only the thread of the test wait.
#[derive(Clone, Default)]
struct Latch(Arc<(Mutex<bool>, Condvar)>);

impl Latch {
  fn open(&self) {
    *self.0 .0.lock().expect("latch") = true;
    self.0 .1.notify_all();
  }

  /// `Await.ready(latch, 10.seconds)`.
  fn ready(&self) {
    let (is_open, opened) = &*self.0;
    let limit = dilated(Duration::from_secs(10));
    let (guard, wait) =
      opened.wait_timeout_while(is_open.lock().expect("latch"), limit, |is_open| !*is_open).expect("latch");
    drop(guard);
    assert!(!wait.timed_out(), "the latch did not open within {limit:?}");
  }
}

/// The `default-dispatcher` section of `ManyRecoveriesSpec.scala:55-61`.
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

struct TestPersistentActor {
  name: String,
  latch: Option<Latch>,
}

impl PersistentActorBehavior for TestPersistentActor {
  fn persistence_id(&self) -> &str {
    &self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if let (RecoveryEvent::Event(_), Some(latch)) = (event, &self.latch) {
      latch.ready();
    }
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    let Some(Cmd(s)) = message.downcast_ref::<Cmd>() else { return Ok(()) };
    let s = *s;
    context.persist(Message::new(s.to_string()), move |this, context, _| {
      context.sender().tell(format!("{}-{s}-{}", this.name, context.last_sequence_nr()), context.self_ref());
      Ok(())
    })
  }
}

fn test_props(name: String, latch: Option<Latch>) -> Props {
  EventsourcedActor::props(move || TestPersistentActor { name: name.clone(), latch: latch.clone() })
}

fn many_recoveries_spec() -> FraktorSpec {
  let threads = ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let pool = Arc::new(FixedPool(threads));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)))
    .with_setup(inmem_setup().with_max_concurrent_recoveries(RECOVERIES));
  FraktorSpec::with_setup("ManyRecoveriesSpec", setup)
}

// Many persistent actors must: be able to recovery without overloading
#[test]
fn be_able_to_recover_without_overloading() {
  let mut spec = many_recoveries_spec();
  let mut probe = TestProbe::new(spec.system_mut());
  for n in 1..=ACTORS {
    let actor = spec.system_mut().actor_of(test_props(format!("a{n}"), None));
    probe.send(&actor, Cmd("A"));
    expect(&mut probe, &format!("a{n}-A-1"));
  }

  // This would starve (block) all threads without max-concurrent-recoveries.
  let latch = Latch::default();
  for n in 1..=ACTORS {
    let actor = spec.system_mut().actor_of(test_props(format!("a{n}"), Some(latch.clone())));
    probe.send(&actor, Cmd("B"));
  }
  // The two threads that no recovery blocks make progress.
  for n in 1..=10 {
    let echo = spec.system_mut().actor_of(echo_actor_props());
    probe.send(&echo, n);
    expect(&mut probe, &n);
  }

  latch.open();
  let answers = probe.receive_n(ACTORS, single_expect());
  let answers: BTreeSet<String> =
    answers.iter().map(|answer| answer.downcast_ref::<String>().expect("an answer").clone()).collect();
  assert_eq!(answers, (1..=ACTORS).map(|n| format!("a{n}-B-2")).collect());
}
