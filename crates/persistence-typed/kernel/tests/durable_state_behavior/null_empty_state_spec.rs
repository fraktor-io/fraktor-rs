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

//! Port of Pekko v2.0.0 `NullEmptyStateSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).
//!
//! `None` stands for the `null` of the original.

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_actor_typed_kernel::{adapter::typed::TypedActorRefOps, behavior::Behavior};
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::StateSourcedEffectorConfig,
  SnapshotAdapter,
};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{Fixture, InStore},
};

/// The aggregate stores no `None`, so the store only gets texts.
struct SomeText;

impl SnapshotAdapter<Option<String>> for SomeText {
  fn adapt_to_journal(&self, state: &Option<String>) -> Message {
    Message::new(state.clone().expect("a state that was set"))
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<Option<String>, ActorError> {
    payload.downcast_ref::<String>().cloned().map(Some).ok_or_else(|| ActorError::message("not a string"))
  }
}

fn null_state(fixture: &Fixture, store: &InMemoryDurableStateStore) -> Behavior<&'static str> {
  let log = fixture.log.clone();
  let config = StateSourcedEffectorConfig::new("a", || None, SomeText).in_store("test.state", store);
  DurableStateBehavior::from_config(
    config,
    move |state: &Option<String>, command: &&str, _| -> Effect<Option<String>> {
      if *command == "stop" {
        return Effect::stop().into();
      }
      let log = log.clone();
      let next = state.as_ref().map_or_else(|| (*command).to_owned(), |state| format!("{state}:{command}"));
      Effect::persist(Some(next)).then_run(move |state| log.note(state.clone().expect("the new state"))).into()
    },
  )
  .into_behavior()
}

#[test]
fn persist_and_update_state() {
  let (fixture, store) = (Fixture::new(), InMemoryDurableStateStore::new());
  let first = fixture.kit.spawn(null_state(&fixture, &store));
  first.tell("one");
  first.tell("two");
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), ["one", "one:two"]);
  first.tell("stop");
  run_until_idle(&fixture.kit);
  assert!(fixture.kit.system().classic().is_actor_terminated(&first.to_classic().expect("classic")));

  let second = fixture.kit.spawn(null_state(&fixture, &store));
  second.tell("three");
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), ["one:two:three"]);
}
