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

//! Typed `Routers` (`Routers::pool`, `Routers::group`, broadcast predicate, and routing strategies).
//!
//! Teaches:
//! - Defining the routee that every router below runs (`#routee`)
//! - Spawning a round-robin pool router with supervised workers via `Routers::pool` (`#pool`)
//! - Broadcasting matching messages to every pool routee via `PoolRouter::with_broadcast_predicate`
//!   (`#broadcast`)
//! - Discovering routees through `Receptionist` with `Routers::group` (`#group`)
//! - Switching routing strategies (`with_round_robin_routing`, `with_consistent_hashing_routing`,
//!   `with_random_routing`) (`#strategy`)
//! - Running pool routees on the blocking dispatcher with `PoolRouter::with_routee_props`
//!   (`#pool-dispatcher`)
//! - Sending commands with the same key to the same group routee with
//!   `GroupRouter::with_consistent_hashing_routing` (`#consistent-hashing`)
//!
//! The actors and router builders live in `fraktor_examples::typed_routers`, so this example and
//! its tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/RouterSpec.scala`
//! (`#routee`, `#pool`, `#broadcast`, `#group`, `#strategy`, `#pool-dispatcher`, `#consistent-hashing`)
//!
//! Run:
//! `cargo run -p fraktor-examples --example typed_routers`

use std::{
  collections::{BTreeMap, BTreeSet},
  io::{self, Write},
  num::NonZeroU32,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::Dispatchers;
use fraktor_actor_kernel::kernel::dispatch::Throughput;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_BLOCKING_IO_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_typed_kernel::{
  props::DispatcherSelector,
  receptionist::{Listing, Receptionist, ServiceKey},
};
use fraktor_examples::{
  run_example,
  typed_routers::{
    blocking_pool, broadcast_pool, consistent_hashing_group, consistent_hashing_pool, group_router, log_pool,
    random_pool, registered_worker, round_robin_group_router, worker_service_key, WorkerCommand, WorkerHandled,
  },
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const VIRTUAL_NODES_FACTOR: NonZeroU32 = NonZeroU32::new(10).unwrap();

fn collect_handled(probe: &TestProbe<WorkerHandled>, count: usize) -> Vec<WorkerHandled> {
  (0..count).map(|_| probe.receive_message()).collect()
}

fn wait_for_service_count(listings: &TestProbe<Listing>, key: &ServiceKey<WorkerCommand>, expected: usize) {
  loop {
    let listing = listings.receive_message();
    if listing.service_instances(key).len() == expected {
      break;
    }
  }
}

fn run_pool_section(kit: &mut ActorTestKit, out: &mut dyn Write) -> io::Result<()> {
  let probe = kit.create_test_probe::<WorkerHandled>();
  let pool = kit.spawn_named(log_pool(4, probe.actor_ref().clone()), "worker-pool");
  for idx in 0..4 {
    pool.tell(WorkerCommand::DoLog { text: format!("msg-{idx}") });
  }
  let handled = collect_handled(&probe, 4);
  let routees: BTreeSet<&str> = handled.iter().map(WorkerHandled::worker).collect();
  writeln!(out, "[pool] pool_size=4 handled={} distinct_routees={}", handled.len(), routees.len())
}

fn run_broadcast_section(kit: &mut ActorTestKit, out: &mut dyn Write) -> io::Result<()> {
  let probe = kit.create_test_probe::<WorkerHandled>();
  let pool = kit.spawn_named(broadcast_pool(4, probe.actor_ref().clone()), "broadcast-pool");
  pool.tell(WorkerCommand::DoBroadcastLog { text: String::from("reload-config") });
  let broadcast_handled = collect_handled(&probe, 4);
  let broadcast_routees: BTreeSet<&str> = broadcast_handled.iter().map(WorkerHandled::worker).collect();

  pool.tell(WorkerCommand::DoLog { text: String::from("single-task") });
  let unicast = probe.receive_message();
  let unicast_count = usize::from(!unicast.is_broadcast());
  writeln!(
    out,
    "[broadcast] broadcast_handled={} broadcast_routees={} unicast_handled={unicast_count}",
    broadcast_handled.len(),
    broadcast_routees.len(),
  )
}

fn run_group_sections(kit: &mut ActorTestKit, out: &mut dyn Write) -> io::Result<()> {
  let key = worker_service_key();
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  wait_for_service_count(&listings, &key, 0);

  let probe = kit.create_test_probe::<WorkerHandled>();
  drop(kit.spawn_named(registered_worker(probe.actor_ref().clone()), "worker-1"));
  drop(kit.spawn_named(registered_worker(probe.actor_ref().clone()), "worker-2"));
  wait_for_service_count(&listings, &key, 2);

  let group = kit.spawn_named(group_router(key.clone()), "worker-group");
  for idx in 0..4 {
    group.tell(WorkerCommand::DoLog { text: format!("group-{idx}") });
  }
  let group_handled = collect_handled(&probe, 4);
  let all_registered = group_handled.iter().all(|entry| matches!(entry.worker(), "worker-1" | "worker-2"));
  writeln!(out, "[group] registered=2 handled={} all_registered={all_registered}", group_handled.len())?;

  let rr_group = kit.spawn_named(round_robin_group_router(key), "worker-group-rr");
  for idx in 0..4 {
    rr_group.tell(WorkerCommand::DoLog { text: format!("rr-{idx}") });
  }
  let rr_handled = collect_handled(&probe, 4);
  let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
  for entry in &rr_handled {
    *counts.entry(entry.worker()).or_insert(0) += 1;
  }
  let worker_1 = counts.get("worker-1").copied().unwrap_or(0);
  let worker_2 = counts.get("worker-2").copied().unwrap_or(0);
  writeln!(out, "[strategy:group-round-robin] worker-1={worker_1} worker-2={worker_2}")?;

  let hash_group = kit.spawn_named(consistent_hashing_group(worker_service_key(), VIRTUAL_NODES_FACTOR), "hash-group");
  for (hash_key, text) in [("123", "Text1"), ("123", "Text2"), ("zh3", "Text3"), ("zh3", "Text4")] {
    hash_group.tell(WorkerCommand::DoKeyedLog { key: hash_key.to_owned(), text: text.to_owned() });
  }
  let hash_handled = collect_handled(&probe, 4);
  let routees_for = |texts: [&str; 2]| -> BTreeSet<&str> {
    hash_handled.iter().filter(|entry| texts.contains(&entry.text())).map(WorkerHandled::worker).collect()
  };
  writeln!(
    out,
    "[consistent-hashing:group] key-123=2(routees={}) key-zh3=2(routees={})",
    routees_for(["Text1", "Text2"]).len(),
    routees_for(["Text3", "Text4"]).len(),
  )
}

fn run_pool_strategy_sections(kit: &mut ActorTestKit, out: &mut dyn Write) -> io::Result<()> {
  let hash_probe = kit.create_test_probe::<WorkerHandled>();
  let hash_pool =
    kit.spawn_named(consistent_hashing_pool(4, VIRTUAL_NODES_FACTOR, hash_probe.actor_ref().clone()), "hash-pool");
  for idx in 0..3 {
    hash_pool.tell(WorkerCommand::DoKeyedLog { key: String::from("tenant-a"), text: format!("a-{idx}") });
    hash_pool.tell(WorkerCommand::DoKeyedLog { key: String::from("tenant-b"), text: format!("b-{idx}") });
  }
  let hash_handled = collect_handled(&hash_probe, 6);
  let tenant_a_routees: BTreeSet<&str> =
    hash_handled.iter().filter(|entry| entry.text().starts_with("a-")).map(WorkerHandled::worker).collect();
  let tenant_b_routees: BTreeSet<&str> =
    hash_handled.iter().filter(|entry| entry.text().starts_with("b-")).map(WorkerHandled::worker).collect();
  writeln!(
    out,
    "[strategy:pool-consistent-hash] tenant-a=3(routees={}) tenant-b=3(routees={})",
    tenant_a_routees.len(),
    tenant_b_routees.len(),
  )?;

  let random_probe = kit.create_test_probe::<WorkerHandled>();
  let rand_pool = kit.spawn_named(random_pool(4, random_probe.actor_ref().clone()), "random-pool");
  for idx in 0..4 {
    rand_pool.tell(WorkerCommand::DoLog { text: format!("rand-{idx}") });
  }
  let rand_handled = collect_handled(&random_probe, 4);
  writeln!(out, "[strategy:pool-random] handled={}", rand_handled.len())
}

fn dispatching_kit(name: &str) -> ActorTestKit {
  let boundary = ChannelBoundary::new();
  let default_executors = boundary.default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let blocking_executors = boundary.default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Off))
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(
      Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, default_executors, Throughput::new(5))
        .with_executor(DEFAULT_BLOCKING_IO_DISPATCHER_ID, blocking_executors, Throughput::new(1)),
    );
  ActorTestKit::with_setup(name, setup)
}

fn run_pool_dispatcher_section(out: &mut dyn Write) -> io::Result<()> {
  let mut kit = dispatching_kit("typed-routers-pool-dispatcher");
  let probe = kit.create_test_probe::<WorkerHandled>();
  let pool = kit.spawn_named_with_props(
    blocking_pool(2, probe.actor_ref().clone()),
    "blocking-pool",
    DispatcherSelector::same_as_parent(),
  );
  for idx in 0..4 {
    pool.tell(WorkerCommand::DoLog { text: format!("blocking-{idx}") });
  }
  let handled = collect_handled(&probe, 4);
  let on_blocking = handled.iter().all(|entry| entry.thread().contains(DEFAULT_BLOCKING_IO_DISPATCHER_ID));
  kit.shutdown_test_kit();
  writeln!(out, "[pool-dispatcher] handled={} on_blocking_dispatcher={on_blocking}", handled.len())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup("typed-routers", setup);

  run_pool_section(&mut kit, out)?;
  run_broadcast_section(&mut kit, out)?;
  run_group_sections(&mut kit, out)?;
  run_pool_strategy_sections(&mut kit, out)?;

  kit.shutdown_test_kit();
  run_pool_dispatcher_section(out)
}

fn main() -> io::Result<()> {
  run_example(run)
}
