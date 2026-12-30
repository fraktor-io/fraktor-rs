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

//! Port of Pekko v2.0.0 `RuntimeDurableStateStoreSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`), and
//! what an aggregate does without a plugin ID.

use std::task::Waker;

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::typed::TypedActorRefOps};
use fraktor_persistence_kernel::{
  drive,
  extension::{DurableStateStoreRegistry, DurableStateStoreSettings, PersistenceSetup},
};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{settings_of, Fixture},
};

type Aggregate = DurableStateBehavior<String, String>;

fn aggregate(fixture: &Fixture) -> Aggregate {
  let log = fixture.log.clone();
  DurableStateBehavior::new("id1", String::new(), move |state: &String, text: &String| {
    let log = log.clone();
    let saved = if state.is_empty() { text.clone() } else { format!("{state}|{text}") };
    Effect::persist(saved).then_run(move |state: &String| log.note(state.clone()))
  })
}

/// A new store at each call, so only the registry can bring two callers to the same one.
fn config() -> DurableStateStoreSettings {
  DurableStateStoreSettings::new(|_, _| Ok(InMemoryDurableStateStore::new()))
}

fn in_store(fixture: &Fixture, store: &str) -> ActorRef<String> {
  let plugin_id = PersistencePluginId::new(format!("{store}.state")).expect("a plugin ID");
  let actor = aggregate(fixture)
    .with_durable_state_store_plugin_id(plugin_id)
    .with_durable_state_store_plugin_config(config())
    .into_behavior();
  fixture.kit.spawn(actor)
}

fn save(fixture: &Fixture, actor: &ActorRef<String>, text: &str) {
  actor.tell(text.to_owned());
  run_until_idle(&fixture.kit);
}

/// The state of `id1` in the store that the registry finds.
fn stored(fixture: &Fixture, plugin_id: &str, config: Option<&DurableStateStoreSettings>) -> Option<String> {
  let system = fixture.kit.system().classic().downgrade();
  let registry = DurableStateStoreRegistry::get(&system).expect("the registry");
  let store = registry.durable_state_store_for_with_config(plugin_id, config).expect("the store");
  let read = drive(store.get_object("id1"), Waker::noop(), || Err("the store answers at once"));
  let (state, _) = read.expect("an answer").expect("a stored text");
  state.map(|state: Message| state.downcast_ref::<String>().expect("a text").clone())
}

#[test]
fn be_possible_to_configure_at_runtime_and_use_in_multiple_isolated_instances() {
  let fixture = Fixture::new();
  // One actor in each store with the same ID.
  let (first, second) = (in_store(&fixture, "store1"), in_store(&fixture, "store2"));
  save(&fixture, &first, "s1m1");
  save(&fixture, &second, "s2m1");
  assert_eq!(fixture.log.take(), ["s1m1", "s2m1"]);

  assert_eq!(stored(&fixture, "store1.state", Some(&config())).as_deref(), Some("s1m1"));
  assert_eq!(stored(&fixture, "store2.state", Some(&config())).as_deref(), Some("s2m1"));
}

#[test]
fn an_aggregate_without_a_plugin_id_uses_the_default_store() {
  let setup = PersistenceSetup::new()
    .with_durable_state_store("default.state", settings_of(&InMemoryDurableStateStore::new()))
    .with_default_state_store("default.state");
  let fixture = Fixture::with(setup);
  let actor = fixture.kit.spawn(aggregate(&fixture).into_behavior());
  save(&fixture, &actor, "one");
  assert_eq!(stored(&fixture, "default.state", None).as_deref(), Some("one"));
}

#[test]
fn an_aggregate_without_any_store_fails_when_it_starts() {
  let fixture = Fixture::new();
  let actor = fixture.kit.spawn(aggregate(&fixture).into_behavior());
  run_until_idle(&fixture.kit);
  assert!(fixture.kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic")));
}
