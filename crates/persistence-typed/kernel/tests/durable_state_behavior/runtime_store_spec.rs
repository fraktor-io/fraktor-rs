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

//! One persistence ID in two stores.
//!
//! Pekko v2.0.0 `RuntimeDurableStateStoreSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`) selects
//! each store with a plugin ID and a configuration given at runtime. `DurableStateBehavior` has no such
//! selection yet and gets its store as a value, so that case is not ported. This test covers only the
//! isolation of the stores.

use std::sync::Arc;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{Fixture, HeldStore},
};

fn spawn(fixture: &Fixture, store: &HeldStore) -> ActorRef<String> {
  let log = fixture.log.clone();
  let handler = move |_: &String, text: &String| {
    let log = log.clone();
    Effect::persist(text.clone()).then_run(move |state: &String| log.note(state.clone()))
  };
  fixture.kit.spawn(DurableStateBehavior::new("id1", String::new(), Arc::new(store.clone()), handler).into_behavior())
}

fn stored(store: &HeldStore) -> Vec<u8> {
  store.stored("id1").0.expect("a stored state").payload
}

#[test]
fn keep_the_same_persistence_id_apart_in_two_stores() {
  let fixture = Fixture::new();
  // One actor in each store with the same ID.
  let stores = [HeldStore::default(), HeldStore::default()];
  let texts = ["s1m1", "s2m1"];
  for (store, text) in stores.iter().zip(texts) {
    spawn(&fixture, store).tell(text.to_owned());
    run_until_idle(&fixture.kit);
    store.answer();
    run_until_idle(&fixture.kit);
    store.answer();
    run_until_idle(&fixture.kit);
    assert_eq!(fixture.log.take(), [text]);
  }
  assert_eq!(stores.each_ref().map(stored), texts.map(|text| text.as_bytes().to_vec()));
}
