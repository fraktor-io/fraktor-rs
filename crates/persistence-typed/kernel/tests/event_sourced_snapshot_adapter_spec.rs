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

//! `EventSourcedSnapshotAdapterSpec.scala:33-116` over the journal and the snapshot store of the
//! persistence test kit.

mod event_sourced_behavior {
  mod json_serialization;

  pub(crate) use json_serialization::json_serialization;
}

use event_sourced_behavior::json_serialization;
use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_testkit::kit::PersistenceTestKitPlugin;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  SnapshotAdapter,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq)]
struct State(String);

#[derive(Clone)]
struct Command(&'static str);

#[derive(Clone, Deserialize, Serialize)]
struct Event(String);

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct PersistedState(String);

/// `EventSourcedSnapshotAdapterSpec.scala:57-74`.
fn behavior(persistence_id: &str, probe: ActorRef<State>) -> EventSourcedBehavior<Command, Event, State> {
  EventSourcedBehavior::new(
    persistence_id,
    State(String::new()),
    move |state: &State, Command(command): &Command| match *command {
      | "shutdown" => Effect::stop(),
      | "get" => {
        probe.tell(state.clone());
        Effect::none()
      },
      | command => {
        let probe = probe.clone();
        Effect::persist(Event(command.to_owned())).then_run(move |state: &State| probe.tell(state.clone()))
      },
    },
    |State(state): State, Event(event): &Event| State(format!("{state}|{event}")),
  )
}

/// Tells its probes about each conversion.
struct PersistedStateAdapter {
  to_journal: ActorRef<State>,
  from_journal: ActorRef<PersistedState>,
}

impl SnapshotAdapter<State> for PersistedStateAdapter {
  fn adapt_to_journal(&self, state: &State) -> Message {
    self.to_journal.tell(state.clone());
    Message::new(PersistedState(state.0.clone()))
  }

  fn adapt_from_journal(&self, payload: &Message) -> Result<State, ActorError> {
    let persisted = payload
      .downcast_ref::<PersistedState>()
      .ok_or_else(|| ActorError::message(format!("Unexpected: {}", payload.payload_type_name())))?;
    self.from_journal.tell(persisted.clone());
    Ok(State(persisted.0.clone()))
  }
}

/// `EventSourcedSnapshotAdapterSpec.scala:78-113`.
#[test]
fn adapt_snapshots_to_any() {
  let setup = ActorSystemSetup::empty()
    .with_setup(PersistenceTestKitPlugin::persistence_setup())
    .with_setup(json_serialization::<Event, PersistedState>("example.Event", "example.PersistedState"));
  let kit: ActorTestKit = ActorTestKit::with_setup("EventSourcedSnapshotAdapterSpec", setup);
  let states = kit.create_test_probe();
  let from_journal = kit.create_test_probe();
  let to_journal = kit.create_test_probe();
  let adapted = || -> Behavior<Command> {
    behavior("c1", states.actor_ref().clone())
      .snapshot_adapter(PersistedStateAdapter {
        to_journal: to_journal.actor_ref().clone(),
        from_journal: from_journal.actor_ref().clone(),
      })
      .snapshot_when(|_, Event(event), _| event.contains("snapshot"))
      .into_behavior()
  };

  let first = kit.spawn(adapted());
  first.tell(Command("one"));
  states.expect_message(State("|one".to_owned()));
  first.tell(Command("snapshot now"));
  states.expect_message(State("|one|snapshot now".to_owned()));
  to_journal.expect_message(State("|one|snapshot now".to_owned()));
  first.tell(Command("shutdown"));

  let second = kit.spawn(adapted());
  from_journal.expect_message(PersistedState("|one|snapshot now".to_owned()));
  second.tell(Command("get"));
  states.expect_message(State("|one|snapshot now".to_owned()));
}
