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

//! Port of Pekko v2.0.0 `PrimitiveStateSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).

use fraktor_actor_typed_kernel::{adapter::typed::TypedActorRefOps, behavior::Behavior};
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{Fixture, InStore},
};

fn primitive_state(fixture: &Fixture, store: &InMemoryDurableStateStore) -> Behavior<i32> {
  let log = fixture.log.clone();
  DurableStateBehavior::new("a", 0, move |state: &i32, command: &i32| -> Effect<i32> {
    if *command < 0 {
      return Effect::stop().into();
    }
    let log = log.clone();
    Effect::persist(state + command).then_run(move |state: &i32| log.note(state.to_string())).into()
  })
  .in_store("test.state", store)
  .into_behavior()
}

#[test]
fn persist_primitive_state_and_update() {
  let (fixture, store) = (Fixture::new(), InMemoryDurableStateStore::new());
  let first = fixture.kit.spawn(primitive_state(&fixture, &store));
  first.tell(1);
  first.tell(2);
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), ["1", "3"]);
  first.tell(-1);
  run_until_idle(&fixture.kit);
  assert!(fixture.kit.system().classic().is_actor_terminated(&first.to_classic().expect("classic")));

  let second = fixture.kit.spawn(primitive_state(&fixture, &store));
  second.tell(3);
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), ["6"]);
}
