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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/event/AddressTerminatedTopicBenchSpec.scala
//
// The original holds one case. It checks that every subscriber reports its start within
// 10 seconds, and that the system with all of them ends within 10 seconds. It also logs the
// two times without checking them, and this port leaves that out.
//
// The original calls the topic itself, in the constructor and in `postStop`. The topic is
// internal here. So each subscriber watches a remote actor, which subscribes it until it
// has stopped (`DeathWatch.scala:166-181, 242-264`).
//
// The second system runs on a fork-join pool, as every system of the original does, so
// that the subscribers come to the topic from several threads.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const SUBSCRIBERS: usize = 20_000;
const LIMIT: Duration = Duration::from_secs(10);

struct Subscriber {
  test_actor: ActorRef,
}

impl Actor for Subscriber {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let path = ActorPath::from_string("fraktor://peer@10.0.0.2:2552/user/worker#1").expect("a valid path");
    context.watch(&ActorRef::for_remote_path(path))?;
    self.test_actor.tell("started", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn pooled_system(name: &str) -> ActorSystem {
  let threads = NonZeroUsize::new(8).expect("eight threads");
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(ForkJoinExecutorFactory::new(threads)),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

// Original: "Subscribe and unsubscribe of AddressTerminated must be quick"
#[test]
fn subscribe_and_unsubscribe_of_address_terminated_must_be_quick() {
  let mut spec = FraktorSpec::new("AddressTerminatedTopicBenchSpec");
  let mut system = pooled_system("AddressTerminatedTopicBenchSpec2");
  let test_actor = spec.test_actor();

  for _ in 0..SUBSCRIBERS {
    let test_actor = test_actor.clone();
    system.actor_of(Props::new(move || Subscriber { test_actor: test_actor.clone() }));
  }
  // `receive_n` dilates its limit with the same `TestTimeFactor::from_env()`.
  let started = spec.test_kit_mut().receive_n(SUBSCRIBERS, LIMIT);
  assert_eq!(started.len(), SUBSCRIBERS);

  let end = system.terminate();
  let limit = TestTimeFactor::from_env().dilated(LIMIT);
  assert!(end.try_await_result(limit).is_ok(), "the system with all subscribers ends");
}
