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

//! Port of Pekko's `DispatcherActorSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorSpec.scala`).
//!
//! `test-dispatcher` takes the default dispatcher's settings, a pool of
//! threads with throughput 5 (#256). The cases `respect the throughput
//! setting` and `respect throughput deadline` wait inside `receive` for a
//! latch the test thread counts down after it sends more messages; while
//! mailboxes run one at a time under the system's permit (stage 5a of
//! #234), those sends wait for the permit the waiting `receive` holds. They
//! wait for stage 5c (#1224).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TEST_DISPATCHER: &str = "test-dispatcher";
/// The `DefaultTimeout` of the original's test kit.
const TIMEOUT: Duration = Duration::from_secs(5);

fn spec_system() -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(
      Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, pool.clone(), Throughput::new(5))
        .with_executor(TEST_DISPATCHER, pool, Throughput::new(5)),
    );
  ActorSystem::with_setup("DispatcherActorSpec", Arc::new(ChannelBoundary::new()), setup)
}

/// Mirrors `DispatcherActorSpec.TestActor`.
struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>().copied() {
      | Some("Hello") => context.sender().tell("World", context.self_ref()),
      | Some("Failure") => panic!("Expected exception; to test fault-tolerance"),
      | _ => {},
    };
    Ok(())
  }
}

/// Mirrors `OneWayTestActor`, counting down its latch on `"OneWay"`.
struct OneWayTestActor {
  one_way: Arc<Mutex<mpsc::Sender<()>>>,
}

impl Actor for OneWayTestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"OneWay") {
      self.one_way.lock().unwrap().send(()).unwrap();
    };
    Ok(())
  }
}

#[test]
fn support_tell() {
  let mut system = spec_system();
  let (one_way, counted) = mpsc::channel();
  let one_way = Arc::new(Mutex::new(one_way));
  let actor = system
    .actor_of(Props::new(move || OneWayTestActor { one_way: Arc::clone(&one_way) }).with_dispatcher(TEST_DISPATCHER));
  actor.tell("OneWay", system.dead_letters());
  assert!(
    counted.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(1))).is_ok(),
    "the latch was not counted down within 1 second"
  );
  system.stop(&actor);
}

#[test]
fn support_ask_reply() {
  let mut system = spec_system();
  let actor = system.actor_of(Props::new(|| TestActor).with_dispatcher(TEST_DISPATCHER));
  let reply = actor.ask("Hello").await_result(TestTimeFactor::from_env().dilated(TIMEOUT));
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"World"));
  system.stop(&actor);
}
