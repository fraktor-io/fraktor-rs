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

//! Integration tests for `fraktor_examples::typed_routers`.
//!
//! Run:
//! `cargo test -p fraktor-examples --test typed_routers_test`

use std::{
  collections::{BTreeMap, BTreeSet},
  num::NonZeroU32,
  time::Duration,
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
use fraktor_examples::typed_routers::{
  blocking_pool, broadcast_pool, consistent_hashing_group, consistent_hashing_pool, group_router, log_pool,
  random_pool, registered_worker, round_robin_group_router, worker_service_key, WorkerCommand, WorkerHandled,
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

const VIRTUAL_NODES_FACTOR: NonZeroU32 = NonZeroU32::new(10).unwrap();
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(3);

fn quiet_kit(name: &str) -> ActorTestKit {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  ActorTestKit::with_setup(name, setup)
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

fn wait_for_service_count(listings: &TestProbe<Listing>, key: &ServiceKey<WorkerCommand>, expected: usize) {
  loop {
    let listing = listings.receive_message_within(RECEIVE_TIMEOUT);
    if listing.service_instances(key).len() == expected {
      break;
    }
  }
}

#[test]
fn pool_router_distributes_messages_round_robin_across_all_routees() {
  let mut kit = quiet_kit("typed-routers-pool-test");
  let probe = kit.create_test_probe::<WorkerHandled>();
  let pool = kit.spawn_named(log_pool(4, probe.actor_ref().clone()), "worker-pool");

  for idx in 0..8 {
    pool.tell(WorkerCommand::DoLog { text: format!("msg-{idx}") });
  }

  let mut counts: BTreeMap<String, usize> = BTreeMap::new();
  for _ in 0..8 {
    let handled = probe.receive_message_within(RECEIVE_TIMEOUT);
    assert!(!handled.is_broadcast());
    *counts.entry(handled.worker().to_owned()).or_insert(0) += 1;
  }

  assert_eq!(counts.len(), 4, "pool of 4 should use all 4 routees: {counts:?}");
  assert!(
    counts.values().all(|&count| count == 2),
    "round-robin pool should deliver 2 messages per routee: {counts:?}"
  );

  kit.shutdown_test_kit();
}

#[test]
fn broadcast_pool_delivers_matching_messages_to_all_routees_and_unicast_to_one() {
  let mut kit = quiet_kit("typed-routers-broadcast-test");
  let probe = kit.create_test_probe::<WorkerHandled>();
  let no_message_window = kit.test_kit_settings().dilated(Duration::from_millis(50));
  let pool = kit.spawn_named(broadcast_pool(4, probe.actor_ref().clone()), "broadcast-pool");

  pool.tell(WorkerCommand::DoBroadcastLog { text: String::from("reload") });

  let mut routees: BTreeSet<String> = BTreeSet::new();
  for _ in 0..4 {
    let handled = probe.receive_message_within(RECEIVE_TIMEOUT);
    assert!(handled.is_broadcast(), "broadcast message must be flagged as broadcast");
    assert_eq!(handled.text(), "reload");
    routees.insert(handled.worker().to_owned());
  }
  assert_eq!(routees.len(), 4, "broadcast must reach all 4 distinct routees: {routees:?}");

  pool.tell(WorkerCommand::DoLog { text: String::from("single") });
  let unicast = probe.receive_message_within(RECEIVE_TIMEOUT);
  assert!(!unicast.is_broadcast());
  assert_eq!(unicast.text(), "single");
  probe.expect_no_message_within(no_message_window);

  kit.shutdown_test_kit();
}

#[test]
fn group_router_routes_messages_to_registered_receptionist_workers() {
  let mut kit = quiet_kit("typed-routers-group-test");
  let key = worker_service_key();
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  wait_for_service_count(&listings, &key, 0);

  let probe = kit.create_test_probe::<WorkerHandled>();
  drop(kit.spawn_named(registered_worker(probe.actor_ref().clone()), "worker-1"));
  drop(kit.spawn_named(registered_worker(probe.actor_ref().clone()), "worker-2"));
  wait_for_service_count(&listings, &key, 2);

  let group = kit.spawn_named(group_router(key), "worker-group");
  for idx in 0..6 {
    group.tell(WorkerCommand::DoLog { text: format!("group-{idx}") });
  }

  let mut texts: BTreeSet<String> = BTreeSet::new();
  for _ in 0..6 {
    let handled = probe.receive_message_within(RECEIVE_TIMEOUT);
    assert!(
      matches!(handled.worker(), "worker-1" | "worker-2"),
      "unexpected worker handled group message: {}",
      handled.worker(),
    );
    texts.insert(handled.text().to_owned());
  }
  assert_eq!(texts.len(), 6);

  kit.shutdown_test_kit();
}

#[test]
fn group_router_with_round_robin_strategy_balances_evenly_across_workers() {
  let mut kit = quiet_kit("typed-routers-group-rr-test");
  let key = worker_service_key();
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  wait_for_service_count(&listings, &key, 0);

  let probe = kit.create_test_probe::<WorkerHandled>();
  drop(kit.spawn_named(registered_worker(probe.actor_ref().clone()), "worker-1"));
  drop(kit.spawn_named(registered_worker(probe.actor_ref().clone()), "worker-2"));
  wait_for_service_count(&listings, &key, 2);

  let group = kit.spawn_named(round_robin_group_router(key), "worker-group-rr");
  for idx in 0..6 {
    group.tell(WorkerCommand::DoLog { text: format!("rr-{idx}") });
  }

  let mut counts: BTreeMap<String, usize> = BTreeMap::new();
  for _ in 0..6 {
    let handled = probe.receive_message_within(RECEIVE_TIMEOUT);
    *counts.entry(handled.worker().to_owned()).or_insert(0) += 1;
  }
  assert_eq!(counts.get("worker-1").copied(), Some(3));
  assert_eq!(counts.get("worker-2").copied(), Some(3));

  kit.shutdown_test_kit();
}

#[test]
fn consistent_hashing_pool_routes_same_key_to_same_routee() {
  let mut kit = quiet_kit("typed-routers-consistent-hash-test");
  let probe = kit.create_test_probe::<WorkerHandled>();
  let pool = kit.spawn_named(consistent_hashing_pool(4, VIRTUAL_NODES_FACTOR, probe.actor_ref().clone()), "hash-pool");

  for idx in 0..5 {
    pool.tell(WorkerCommand::DoKeyedLog { key: String::from("tenant-a"), text: format!("a-{idx}") });
    pool.tell(WorkerCommand::DoKeyedLog { key: String::from("tenant-b"), text: format!("b-{idx}") });
  }

  let mut tenant_a_routees: BTreeSet<String> = BTreeSet::new();
  let mut tenant_b_routees: BTreeSet<String> = BTreeSet::new();
  for _ in 0..10 {
    let handled = probe.receive_message_within(RECEIVE_TIMEOUT);
    if handled.text().starts_with("a-") {
      tenant_a_routees.insert(handled.worker().to_owned());
    } else if handled.text().starts_with("b-") {
      tenant_b_routees.insert(handled.worker().to_owned());
    }
  }

  assert_eq!(tenant_a_routees.len(), 1, "all tenant-a messages must stick to one routee: {tenant_a_routees:?}");
  assert_eq!(tenant_b_routees.len(), 1, "all tenant-b messages must stick to one routee: {tenant_b_routees:?}");

  kit.shutdown_test_kit();
}

#[test]
fn random_pool_delivers_all_messages_to_pool_routees() {
  let mut kit = quiet_kit("typed-routers-random-pool-test");
  let probe = kit.create_test_probe::<WorkerHandled>();
  let pool = kit.spawn_named(random_pool(4, probe.actor_ref().clone()), "random-pool");

  for idx in 0..8 {
    pool.tell(WorkerCommand::DoLog { text: format!("rand-{idx}") });
  }

  let mut received: BTreeSet<String> = BTreeSet::new();
  for _ in 0..8 {
    let handled = probe.receive_message_within(RECEIVE_TIMEOUT);
    received.insert(handled.text().to_owned());
  }
  assert_eq!(received.len(), 8);

  kit.shutdown_test_kit();
}

#[test]
fn blocking_pool_runs_routees_on_the_blocking_dispatcher() {
  let mut kit = dispatching_kit("typed-routers-pool-dispatcher-test");
  let probe = kit.create_test_probe::<WorkerHandled>();
  let pool = kit.spawn_named_with_props(
    blocking_pool(2, probe.actor_ref().clone()),
    "blocking-pool",
    DispatcherSelector::same_as_parent(),
  );

  for idx in 0..4 {
    pool.tell(WorkerCommand::DoLog { text: format!("blocking-{idx}") });
  }

  let threads: BTreeSet<String> = (0..4).map(|_| probe.receive_message().thread().to_owned()).collect();
  assert!(
    threads.iter().all(|thread| thread.contains(DEFAULT_BLOCKING_IO_DISPATCHER_ID)),
    "routees must run on the blocking dispatcher: {threads:?}"
  );

  kit.shutdown_test_kit();
}

#[test]
fn consistent_hashing_group_routes_same_key_to_same_routee() {
  let mut kit = quiet_kit("typed-routers-consistent-hash-group-test");
  let key = worker_service_key();
  let listings = kit.create_test_probe::<Listing>();
  kit.system().receptionist().tell(Receptionist::subscribe(&key, listings.actor_ref().clone()));
  wait_for_service_count(&listings, &key, 0);

  let probe = kit.create_test_probe::<WorkerHandled>();
  for name in ["worker-1", "worker-2", "worker-3"] {
    drop(kit.spawn_named(registered_worker(probe.actor_ref().clone()), name));
  }
  wait_for_service_count(&listings, &key, 3);

  let group = kit.spawn_named(consistent_hashing_group(key, VIRTUAL_NODES_FACTOR), "hash-group");
  for idx in 0..5 {
    for hash_key in ["123", "zh3"] {
      group.tell(WorkerCommand::DoKeyedLog { key: hash_key.to_owned(), text: format!("{hash_key}-{idx}") });
    }
  }

  let mut routees_by_key: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  for _ in 0..10 {
    let handled = probe.receive_message();
    let hash_key = handled.text().split('-').next().unwrap_or_default().to_owned();
    routees_by_key.entry(hash_key).or_default().insert(handled.worker().to_owned());
  }
  assert_eq!(routees_by_key.len(), 2, "both keys must be routed: {routees_by_key:?}");
  assert!(
    routees_by_key.values().all(|routees| routees.len() == 1),
    "each key must stick to one routee: {routees_by_key:?}"
  );

  kit.shutdown_test_kit();
}
