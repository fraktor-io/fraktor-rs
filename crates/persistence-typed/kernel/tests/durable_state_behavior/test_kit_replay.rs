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

//! Runs the durable state test kit through the traces of its contract, over a real actor and store.

use std::sync::Arc;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_port::durable_state::{DurableStateRecord, DurableStateStorePort};
use fraktor_persistence_testkit::{
  memory::InMemoryDurableStateStore,
  state_kit::{DurableStateBehaviorTestKit, SerializationSettings},
};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::actor_test_kit::{ActorTestKit, TestKitCommand};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver},
  state_sourced_effector::now,
};

const SPEC: &str = "../../persistence/testkit/specs/interface/durable_state_behavior_test_kit_contract.qnt";
/// The runs of the contract, each with its number of states.
const RUNS: [(&str, usize); 4] = [("commandTest", 5), ("restartTest", 6), ("clearTest", 5), ("createAgainTest", 5)];
const ID: &str = "counter";
const OTHER: &str = "other";

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Add,
  AddAndReply(ActorRef<i32>),
  Read,
}

type Kit<'a> = DurableStateBehaviorTestKit<'a, Command, i32, TestKitCommand>;

/// The fields of the contract that a caller of the test kit and its store can see.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  count: i32,
  revision: u64,
  other: bool,
  returned: i32,
  reply: i32,
}

struct TestKitDriver<'a> {
  actors: &'a ActorTestKit,
  store: Arc<InMemoryDurableStateStore>,
  kit: Option<Kit<'a>>,
  returned: i32,
  reply: i32,
}

impl<'a> TestKitDriver<'a> {
  fn new(actors: &'a ActorTestKit) -> Self {
    let store = Arc::new(InMemoryDurableStateStore::new());
    Self { actors, store, kit: None, returned: 0, reply: 0 }
  }

  /// The commands have no serializer, so the test kit checks only the states.
  fn create(&mut self) {
    let handler = |count: &i32, command: &Command| -> Effect<i32> {
      match command {
        | Command::Add => Effect::persist(count + 1).into(),
        | Command::AddAndReply(to) => Effect::persist(count + 1).then_reply(to.clone(), |count| *count).into(),
        | Command::Read => Effect::none().into(),
      }
    };
    let behavior = DurableStateBehavior::new(ID, 0, self.store.clone(), handler).into_behavior();
    let settings = SerializationSettings::ENABLED.with_verify_commands(false).with_verify_equality(true);
    let kit = Kit::with_settings(self.actors, self.store.clone(), behavior, settings);
    self.returned = kit.state();
    self.kit = Some(kit);
  }

  fn kit(&mut self) -> &mut Kit<'a> {
    self.kit.as_mut().expect("a trace creates the test kit first")
  }

  fn write_other(&self) {
    let record = DurableStateRecord {
      persistence_id: OTHER.to_owned(),
      revision: 1,
      payload: Vec::new(),
      serializer_id: 0,
      manifest: String::new(),
      tag: String::new(),
      timestamp_millis: 0,
    };
    assert_eq!(now(self.store.upsert_object(record)), Ok(()));
  }
}

impl ItfReplayDriver for TestKitDriver<'_> {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.reply = 0;
    match step.action_taken() {
      | "Create" | "CreateAgain" => self.create(),
      | "WriteOther" => self.write_other(),
      | "RunCommand" => self.returned = *self.kit().run_command(Command::Add).state(),
      | "RunCommandWithReply" => {
        let result = self.kit().run_command_with_reply(Command::AddAndReply);
        (self.returned, self.reply) = (*result.state(), *result.reply());
      },
      | "RunRead" => self.returned = *self.kit().run_command(Command::Read).state(),
      | "Restart" => self.returned = *self.kit().restart().state(),
      | "Clear" => {
        self.kit().clear();
        self.returned = self.kit().state();
      },
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(Seen {
      count: self.kit.as_ref().expect("a test kit").state(),
      revision: self.store.stored_revision(ID),
      other: self.store.stored_revision(OTHER) > 0,
      returned: self.returned,
      reply: self.reply,
    })
  }
}

impl Driver for TestKitDriver<'_> {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for TestKitDriver<'_> {}

impl State<TestKitDriver<'_>> for Seen {
  fn from_driver(driver: &TestKitDriver<'_>) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_test_kit_follows_the_contract() {
  let actors = ActorTestKit::new("DurableStateTestKitMbt");
  replay_mbt(SPEC, &RUNS, || TestKitDriver::new(&actors));
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_test_kit_rejects_broken_contracts() {
  let actors = ActorTestKit::new("DurableStateTestKitMutants");
  let mutants = [
    Mutant {
      name: "BugStateBeforeTheWrite",
      run: "commandTest",
      edits: &[("returned: s.count + 1, reply: 0 }", "returned: s.count, reply: 0 }")],
      violates: ("aResultShowsTheStateAfterTheCommand", "runCommand"),
      diverges: "commandTest step 2 RunCommand.returned: expected 0, got 1",
    },
    Mutant {
      name: "BugRestartForgets",
      run: "restartTest",
      edits: &[("count: s.revision, returned: s.revision, reply: 0 }", "count: 0, returned: 0, reply: 0 }")],
      violates: ("theActorAndTheStoreAgree", "restart"),
      diverges: "restartTest step 4 Restart.count: expected 0, got 2",
    },
    Mutant {
      name: "BugClearKeepsTheState",
      run: "clearTest",
      edits: &[("restarted({ ...s, revision: 0 })", "restarted(s)")],
      violates: ("aClearForgetsTheAggregate", "clear"),
      diverges: "clearTest step 3 Clear.count: expected 1, got 0",
    },
    Mutant {
      name: "BugNewKitKeepsTheStore",
      run: "createAgainTest",
      edits: &[("take(CreateAgain, created(false))", "take(CreateAgain, created(state.other))")],
      violates: ("aNewKitEmptiesTheStore", "createAgain"),
      diverges: "createAgainTest step 3 CreateAgain.other: expected true, got false",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || TestKitDriver::new(&actors));
}
