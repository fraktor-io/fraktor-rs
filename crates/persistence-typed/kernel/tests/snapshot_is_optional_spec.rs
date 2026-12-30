// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `SnapshotIsOptionalSpec.scala:33-110` over the in-memory journal and snapshot store. The original uses the
//! local snapshot store, which deserializes its files itself. Here the actor in front of every store does.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
  snapshot::{SnapshotStore, SnapshotStoreSettings},
};
use fraktor_persistence_testkit::memory::{InMemoryJournal, InMemorySnapshotStore};
use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit};

const JOURNAL: &str = "inmem";
const SNAPSHOT_STORE: &str = "optional-snapshots";

#[derive(Clone, Debug, PartialEq)]
struct State1(String);

fn state1(field1: &str) -> State1 {
  State1(field1.to_owned())
}

/// Writes a state and cannot read it back, as the constructor of the original `State1` that Jackson calls
/// always throws (`SnapshotIsOptionalSpec.scala:40-46`).
struct WriteOnlySerializer;

impl Serializer for WriteOnlySerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9_492)
  }

  fn class_name(&self) -> &str {
    "example.WriteOnlySerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let State1(field1) = message.downcast_ref().expect("the serializer is bound to `State1` only");
    Ok(field1.clone().into_bytes())
  }

  fn deserialize_binary(
    &self,
    _: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Err(SerializationError::new(SerializationErrorKind::NotSerializable, "Deserialization error"))
  }
}

/// `SnapshotIsOptionalSpec.scala:34-39`.
fn test_kit() -> ActorTestKit {
  let journal = PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(InMemoryJournal::new)));
  let snapshot_store = PluginSettings::new(|_, _| Ok(SnapshotStore::props(InMemorySnapshotStore::new)))
    .with_snapshot_store(SnapshotStoreSettings::new().with_snapshot_is_optional(true));
  let persistence = PersistenceSetup::new()
    .with_plugin(JOURNAL, journal)
    .with_default_journal(JOURNAL)
    .with_plugin(SNAPSHOT_STORE, snapshot_store)
    .with_default_snapshot_store(SNAPSHOT_STORE);
  let serialization = SerializationSetup::new(|cx| {
    let state = cx.types().register::<State1>("example.State1");
    vec![SerializerDetails::new("write-only", Arc::new(WriteOnlySerializer), vec![state])]
  });
  let setup = ActorSystemSetup::empty().with_setup(persistence).with_setup(serialization);
  ActorTestKit::with_setup("SnapshotIsOptionalSpec", setup)
}

/// `SnapshotIsOptionalSpec.scala:60-75`.
fn behavior(persistence_id: &str, probe: &ActorRef<State1>) -> EventSourcedBehavior<String, String, State1> {
  let probe = probe.clone();
  EventSourcedBehavior::new(
    persistence_id,
    state1(""),
    move |state: &State1, command: &String| -> Effect<String, State1> {
      if command == "get" {
        probe.tell(state.clone());
        return Effect::none().into();
      }
      let probe = probe.clone();
      Effect::persist(command.clone()).then_run(move |state: &State1| probe.tell(state.clone())).into()
    },
    |State1(field1), event: &String| State1(format!("{field1}|{event}")),
  )
}

/// `SnapshotIsOptionalSpec.scala:79-98`. The events give the same state as the snapshot, so the spec also
/// waits for the log entry of the fallback, which a missing snapshot does not write
/// (`ReplayingSnapshot.scala:205-211`).
#[test]
fn fall_back_to_events_when_deserialization_error() {
  let kit = test_kit();
  let states = kit.create_test_probe();
  let first = behavior("c1", states.actor_ref()).snapshot_when(|_, event, _| event.contains("snapshot"));
  let first = kit.spawn(first.into_behavior());
  first.tell("one".to_owned());
  states.expect_message(state1("|one"));
  first.tell("snapshot now".to_owned());
  states.expect_message(state1("|one|snapshot now"));
  kit.stop(&first);

  let states = kit.create_test_probe();
  LoggingTestKit::info("Snapshot load error for persistenceId [c1]").expect(kit.system(), || {
    let second = kit.spawn(behavior("c1", states.actor_ref()).into_behavior());
    second.tell("get".to_owned());
    states.expect_message(state1("|one|snapshot now"));
    kit.stop(&second);
  });
}

/// `SnapshotIsOptionalSpec.scala:100-107`.
#[test]
fn fail_fast_if_used_with_retention_criteria_with_delete_events() {
  let kit = test_kit();
  let states = kit.create_test_probe();
  let retention = RetentionCriteria::snapshot_every(10, 3, true).expect("valid criteria");
  let actor = kit.spawn(behavior("c2", states.actor_ref()).with_retention(retention).into_behavior());
  kit.create_test_probe::<()>().expect_terminated(&actor);
}
