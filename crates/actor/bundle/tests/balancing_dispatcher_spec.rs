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

//! Port of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/BalancingDispatcherSpec.scala`.
//!
//! The original reads `mailbox.hasMessages` and the actor's own counter from
//! its cell. The port counts the messages each actor finished: when the two
//! counts add up to every message sent, neither mailbox holds one.

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const POOLED_DISPATCHER: &str = "pooled-dispatcher";
const MESSAGES: usize = 110;

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

struct DelayableActor {
  name: &'static str,
  delay: u64,
  finished: mpsc::Sender<&'static str>,
}

impl Actor for DelayableActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<i32>() {
      thread::sleep(dilated(self.delay));
      self.finished.send(self.name).expect("the test reads the counts");
    }
    Ok(())
  }
}

fn delayable(name: &'static str, delay: u64, finished: &mpsc::Sender<&'static str>) -> Props {
  let finished = Mutex::new(finished.clone());
  Props::new(move || DelayableActor { name, delay, finished: finished.lock().unwrap().clone() })
    .with_dispatcher(POOLED_DISPATCHER)
}

fn spec_system() -> ActorSystem {
  let config = DispatcherConfig { id: POOLED_DISPATCHER.to_string(), kind: DispatcherKind::Balancing };
  let executor = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(8).unwrap()));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(
      // The guardian that starts the actors needs threads as well.
      Dispatchers::new(vec![config])
        .with_executor(DEFAULT_DISPATCHER_ID, executor.clone(), Throughput::new(5))
        .with_executor(POOLED_DISPATCHER, executor, Throughput::new(1)),
    );
  ActorSystem::with_setup("BalancingDispatcherSpec", Arc::new(ChannelBoundary::new()), setup)
}

// "have fast actor stealing work from slow actor"
#[test]
fn have_fast_actor_stealing_work_from_slow_actor() {
  let mut system = spec_system();
  let (sender, finished) = mpsc::channel();
  let slow = system.actor_of(delayable("slow", 50, &sender));
  let fast = system.actor_of(delayable("fast", 10, &sender));

  let mut sent_to_fast = 0;
  for i in 1..=100_i32 {
    // send most work to slow actor
    if i % 20 == 0 {
      fast.tell(i, fast.no_sender());
      sent_to_fast += 1;
    } else {
      slow.tell(i, slow.no_sender());
    }
  }

  // now send some messages to actors to keep the dispatcher dispatching messages
  for i in 1..=10_i32 {
    thread::sleep(dilated(150));
    if i % 2 == 0 {
      fast.tell(i, fast.no_sender());
      sent_to_fast += 1;
    } else {
      slow.tell(i, slow.no_sender());
    }
  }

  let names: Vec<_> =
    (0..MESSAGES).map(|_| finished.recv_timeout(dilated(30_000)).expect("every message is processed")).collect();
  let by_fast = names.iter().filter(|name| **name == "fast").count();
  let by_slow = names.len() - by_fast;
  assert!(by_fast > sent_to_fast, "the fast actor processed {by_fast} of {sent_to_fast} sent to it");
  assert!(by_fast > by_slow, "the fast actor processed {by_fast}, the slow one {by_slow}");
  system.stop(&slow);
  system.stop(&fast);
}
