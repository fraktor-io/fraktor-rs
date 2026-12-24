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

// Ported from Pekko v2.0.0:
//   actor-tests/src/test/scala/org/apache/pekko/routing/RouteeCreationSpec.scala
//
// The default dispatcher runs on a fork-join pool of eight threads, as
// `PekkoSpec.testConf` sets it, so the first routees run while the pool still
// creates the others.

use core::time::Duration;
use std::num::NonZeroUsize;
use std::sync::Arc;

use fraktor_actor::adaptor;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::ReceiveWhile;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const ROUTEES: usize = 100;

fn eight_threads() -> FraktorSpec {
  let threads = NonZeroUsize::new(8).expect("eight threads");
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(ForkJoinExecutorFactory::new(threads)),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty().with_setup(adaptor::std_dispatcher_prerequisites()).with_setup(dispatchers);
  FraktorSpec::with_setup("RouteeCreationSpec", setup)
}

fn round_robin_pool(routee: Props) -> Props {
  routee.with_router(RouterConfig::new(PoolKind::RoundRobin, ROUTEES))
}

/// Expects no message, as an actor with `Actor.emptyBehavior`.
struct EmptyRoutee;

impl Actor for EmptyRoutee {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn creating_routees_results_in_visible_routees() {
  let mut spec = eight_threads();
  let test_actor = spec.test_actor();
  let routee = Props::with_context(move |context| {
    let path = context.self_ref().path();
    context.actor_selection(&path).tell(Identify::new(path.clone()), test_actor.clone());
    EmptyRoutee
  });

  spec.system_mut().actor_of(round_robin_pool(routee));

  for i in 1..=ROUTEES {
    let identity: ActorIdentity = spec.expect_msg_type();
    assert!(identity.actor_ref().is_some(), "routee {i} was not found");
  }
  spec.terminate();
}

struct ForwardingRoutee {
  test_actor: ActorRef,
}

impl Actor for ForwardingRoutee {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"one") {
      self.test_actor.forward(Message::new("two"), context);
    }
    Ok(())
  }
}

#[test]
fn creating_routees_allows_sending_to_the_parent() {
  let mut spec = eight_threads();
  let test_actor = spec.test_actor();
  let routee = Props::with_context(move |context| {
    let routee = context.self_ref();
    context.parent().tell("one", routee);
    ForwardingRoutee { test_actor: test_actor.clone() }
  });

  spec.system_mut().actor_of(round_robin_pool(routee));

  let two = |message: &Message| (message.downcast_ref::<&'static str>() == Some(&"two")).then_some(());
  let got = spec.receive_while(ReceiveWhile::new().messages(ROUTEES), two).len();
  spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
  assert_eq!(got, ROUTEES, "got only {got}");
  spec.terminate();
}
