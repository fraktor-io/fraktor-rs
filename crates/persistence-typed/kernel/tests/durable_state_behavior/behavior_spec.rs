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

//! Port of Pekko v2.0.0 `DurableStateBehaviorSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{Fixture, InStore},
};

/// The clone is for the aggregate, which keeps a command that it stashes.
#[derive(Clone)]
enum Command {
  IncrementWithConfirmation,
  GetValue,
  DeleteWithConfirmation,
  IncrementBy(i32),
}

fn on_command(probe: &ActorRef<String>, state: i32, command: &Command) -> Effect<i32> {
  let probe = probe.clone();
  match command {
    | Command::IncrementBy(by) => Effect::persist(state + by).into(),
    | Command::IncrementWithConfirmation => {
      Effect::persist(state + 1).then_run(move |_| probe.tell("Done".to_owned())).into()
    },
    | Command::GetValue => {
      probe.tell(format!("State({state})"));
      Effect::none().into()
    },
    | Command::DeleteWithConfirmation => Effect::delete().then_run(move |_| probe.tell("Done".to_owned())).into(),
  }
}

/// Sends `commands` to a new `DurableStateBehaviorSpec.counter`, and compares what the probe gets.
fn assert_replies(id: &str, commands: &[Command], replies: &[&str]) {
  let fixture = Fixture::new();
  let log = fixture.log.clone();
  let probe = fixture.kit.spawn(Behaviors::receive_message(move |reply: String| {
    log.note(reply);
    Behaviors::same()
  }));
  let handler = move |state: &i32, command: &Command| on_command(&probe, *state, command);
  let counter = DurableStateBehavior::new(id, 0, handler).in_store("test.state", &InMemoryDurableStateStore::new());
  let counter = fixture.kit.spawn(counter.into_behavior());
  commands.iter().for_each(|command| counter.tell(command.clone()));
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), replies);
}

#[test]
fn persist_and_update_state() {
  assert_replies(
    "c1",
    &[
      Command::IncrementWithConfirmation,
      Command::GetValue,
      Command::IncrementBy(5),
      Command::IncrementWithConfirmation,
      Command::GetValue,
    ],
    &["Done", "State(1)", "Done", "State(7)"],
  );
}

#[test]
fn delete_state() {
  let commands = [Command::IncrementWithConfirmation, Command::DeleteWithConfirmation, Command::GetValue];
  assert_replies("c2", &commands, &["Done", "Done", "State(0)"]);
}

#[test]
fn handle_commands_sequentially() {
  assert_replies(
    "c3",
    &[
      Command::IncrementWithConfirmation,
      Command::IncrementWithConfirmation,
      Command::IncrementWithConfirmation,
      Command::GetValue,
      Command::DeleteWithConfirmation,
      Command::GetValue,
    ],
    &["Done", "Done", "Done", "State(3)", "Done", "State(0)"],
  );
}
