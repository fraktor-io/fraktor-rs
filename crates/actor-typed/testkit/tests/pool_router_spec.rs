// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/routing/PoolRouterSpec.scala`
//! (#2626): the dispatcher the routees of a pool run on.
//!
//! The original tells the dispatcher by the name of the thread a routee runs
//! on. The port gives the test kit's system executors for Pekko's default and
//! blocking dispatchers on the threads of the system's `ChannelBoundary`, with
//! the throughputs of Pekko's `reference.conf` (`default-dispatcher` 5 at
//! L622, `default-blocking-io-dispatcher` 1 at L656), so that a routee runs on
//! a thread named `<system>-<dispatcher id>-N`, as in Pekko.

use std::thread;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  props::DispatcherSelector,
  routing::Routers,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const SYSTEM_NAME: &str = "PoolRouterSpec";

/// The test kit whose system runs Pekko's default and blocking dispatchers on
/// named threads.
fn dispatching_test_kit() -> ActorTestKit {
  let boundary = ChannelBoundary::new();
  let default_executors = boundary.default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let blocking_executors = boundary.default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(
    Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, default_executors, Throughput::new(5))
      .with_executor(DEFAULT_BLOCKING_IO_DISPATCHER_ID, blocking_executors, Throughput::new(1)),
  );
  ActorTestKit::with_setup(SYSTEM_NAME, setup)
}

/// `PoolRouterSpec.RouteeBehavior.WhichDispatcher`.
#[derive(Clone, Debug)]
struct WhichDispatcher(ActorRef<String>);

/// `PoolRouterSpec.RouteeBehavior`.
fn routee_behavior() -> Behavior<WhichDispatcher> {
  Behaviors::receive_message(|WhichDispatcher(reply_to)| {
    reply_to.tell(thread::current().name().unwrap_or_default().to_owned());
    Behaviors::same()
  })
}

// "PoolRouter" must "use the default dispatcher per default for its routees"
// (PoolRouterSpec.scala:43-50).
#[test]
fn pool_router_must_use_the_default_dispatcher_per_default_for_its_routees() {
  let kit = dispatching_test_kit();
  let probe = kit.create_test_probe::<String>();
  let pool = kit.spawn_named(Routers::pool(1, routee_behavior()).into(), "default-pool");
  pool.tell(WhichDispatcher(probe.actor_ref().clone()));

  let response = probe.receive_message();
  assert!(response.starts_with("PoolRouterSpec-pekko.actor.default-dispatcher"), "unexpected thread: {response}");
}

// "PoolRouter" must "use the specified dispatcher for its routees"
// (PoolRouterSpec.scala:52-61).
#[test]
fn pool_router_must_use_the_specified_dispatcher_for_its_routees() {
  let kit = dispatching_test_kit();
  let probe = kit.create_test_probe::<String>();
  let pool = kit.spawn_named(
    Routers::pool(1, routee_behavior()).with_routee_props(DispatcherSelector::blocking()).into(),
    "pool-with-blocking-routees",
  );
  pool.tell(WhichDispatcher(probe.actor_ref().clone()));

  let response = probe.receive_message();
  assert!(
    response.starts_with("PoolRouterSpec-pekko.actor.default-blocking-io-dispatcher"),
    "unexpected thread: {response}"
  );
}
