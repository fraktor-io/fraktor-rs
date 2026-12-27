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

//! Port of Pekko's `ConsistencySpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/actor/ConsistencySpec.scala`).
//!
//! The original runs the actors of `consistency-dispatcher` on a fork-join
//! pool of more threads than cores, and so does the port. The upstream case
//! would also pass if the pool ran one mailbox at a time, so
//! `consistency_dispatcher_overlaps_mailbox_runs` proves that the runs overlap
//! on distinct worker threads of one system.

use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{self, ThreadId};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory,
  thread_pool::{scaled_pool_size, ForkJoinExecutorFactory},
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::TestKit;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const MIN_THREADS: usize = 1;
const MAX_THREADS: usize = 2000;
const FACTOR: f64 = 1.5;
const STEPS: i64 = 10_000;

fn threads() -> usize {
  scaled_pool_size(MIN_THREADS, FACTOR, MAX_THREADS)
}

/// Mirrors `CacheMisaligned`: fields the actor writes without fences.
struct CacheMisaligned {
  value: i64,
}

/// Mirrors `ConsistencyCheckingActor`.
struct ConsistencyCheckingActor {
  left: CacheMisaligned,
  right: CacheMisaligned,
  last_step: i64,
}

impl Actor for ConsistencyCheckingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(step) = message.downcast_ref::<i64>().copied() {
      if self.last_step != step - 1 {
        let failure = format!("Test failed: Last step {}, this step {step}", self.last_step);
        context.sender().tell(failure, context.self_ref());
      }
      let should_be_forty_two = self.left.value + self.right.value;
      if should_be_forty_two == 42 {
        self.left.value += 1;
        self.right.value -= 1;
      } else {
        context.sender().tell("Test failed: 42 failed", context.self_ref());
      }
      self.last_step = step;
    } else if message.downcast_ref::<&str>() == Some(&"done") {
      context.sender().tell("done", context.self_ref());
      let me = context.self_ref();
      context.stop(&me);
    };
    Ok(())
  }
}

impl ConsistencyCheckingActor {
  fn new() -> Self {
    Self { left: CacheMisaligned { value: 42 }, right: CacheMisaligned { value: 0 }, last_step: -1 }
  }
}

fn consistency_checking_actor() -> Props {
  Props::new(ConsistencyCheckingActor::new)
}

/// The worker threads that are inside a mailbox run at the same time.
#[derive(Default)]
struct Meeting {
  threads: Mutex<Vec<ThreadId>>,
  arrival: Condvar,
}

impl Meeting {
  /// Holds the calling mailbox run until a second one has arrived. Returns
  /// whether that happened.
  fn join(&self) -> bool {
    let mut threads = self.threads.lock().unwrap_or_else(PoisonError::into_inner);
    threads.push(thread::current().id());
    self.arrival.notify_all();
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(30));
    let (_threads, waited) = self
      .arrival
      .wait_timeout_while(threads, limit, |threads| threads.len() < 2)
      .unwrap_or_else(PoisonError::into_inner);
    !waited.timed_out()
  }
}

/// A `ConsistencyCheckingActor` whose first step meets another actor's.
struct MeetingActor {
  checker: ConsistencyCheckingActor,
  meeting: Arc<Meeting>,
}

impl Actor for MeetingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<i64>() == Some(&0) && !self.meeting.join() {
      context.sender().tell("Test failed: no other mailbox ran at the same time", context.self_ref());
    }
    self.checker.receive(context, message)
  }
}

fn spec_system() -> ActorSystem {
  let pool = ForkJoinExecutorFactory::new(NonZeroUsize::new(threads()).expect("at least one thread"));
  let dispatchers =
    Dispatchers::with_defaults().with_executor("consistency-dispatcher", Arc::new(pool), Throughput::new(1));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup("ConsistencySpec", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn provide_memory_consistency() {
  let mut kit = TestKit::new(spec_system());
  let no_of_actors = threads() + 1;
  let props = consistency_checking_actor().with_dispatcher("consistency-dispatcher");
  let actors: Vec<_> = (0..no_of_actors).map(|_| kit.system_mut().actor_of(props.clone())).collect();
  let test_actor = kit.test_actor();
  for i in 0..STEPS {
    for actor in &actors {
      actor.tell(i, test_actor.clone());
    }
  }
  for actor in &actors {
    actor.tell("done", test_actor.clone());
  }
  for _ in &actors {
    kit.expect_msg_within(Duration::from_secs(300), &"done");
  }
}

/// Not an upstream case. Two actors hold their first mailbox run until both
/// are inside one, which a dispatcher that runs one mailbox at a time cannot
/// reach.
#[test]
fn consistency_dispatcher_overlaps_mailbox_runs() {
  let mut kit = TestKit::new(spec_system());
  let meeting = Arc::new(Meeting::default());
  let shared = Arc::clone(&meeting);
  let props =
    Props::new(move || MeetingActor { checker: ConsistencyCheckingActor::new(), meeting: Arc::clone(&shared) })
      .with_dispatcher("consistency-dispatcher");
  let actors: Vec<_> = (0..2).map(|_| kit.system_mut().actor_of(props.clone())).collect();
  let test_actor = kit.test_actor();
  for i in 0..100_i64 {
    for actor in &actors {
      actor.tell(i, test_actor.clone());
    }
  }
  for actor in &actors {
    actor.tell("done", test_actor.clone());
  }
  for _ in &actors {
    kit.expect_msg_within(Duration::from_secs(90), &"done");
  }
  let threads = meeting.threads.lock().unwrap();
  assert_eq!(threads.len(), 2, "each actor meets the other once");
  assert_ne!(threads[0], threads[1], "the overlapping runs are on two worker threads");
  assert!(!threads.contains(&thread::current().id()), "the sender ran no mailbox");
}
