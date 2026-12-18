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

//! Port of Pekko's `PinnedActorSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/PinnedActorSpec.scala`).
//!
//! `pinned-dispatcher` is a pinned dispatcher on a thread-pool executor, as
//! in the original's configuration: each actor runs on a thread of its own
//! (#256).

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
const PINNED_DISPATCHER: &str = "pinned-dispatcher";
/// The `DefaultTimeout` of the original's test kit.
const TIMEOUT: Duration = Duration::from_secs(5);

fn spec_system() -> ActorSystem {
  let one = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread")));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(
      Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, one.clone(), Throughput::new(5))
        .with_pinned(PINNED_DISPATCHER, one),
    );
  ActorSystem::with_setup("PinnedActorSpec", Arc::new(ChannelBoundary::new()), setup)
}

/// Mirrors `PinnedActorSpec.TestActor`.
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

/// Counts down `one_way` on `"OneWay"`.
struct OneWay {
  one_way: Arc<Mutex<mpsc::Sender<()>>>,
}

impl Actor for OneWay {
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
  let actor =
    system.actor_of(Props::new(move || OneWay { one_way: Arc::clone(&one_way) }).with_dispatcher(PINNED_DISPATCHER));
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
  let actor = system.actor_of(Props::new(|| TestActor).with_dispatcher(PINNED_DISPATCHER));
  let reply = actor.ask("Hello").await_result(TestTimeFactor::from_env().dilated(TIMEOUT));
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"World"));
  system.stop(&actor);
}
