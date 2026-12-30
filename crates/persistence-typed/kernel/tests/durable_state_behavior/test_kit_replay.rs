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

use std::{
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::Instant,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};
use fraktor_persistence_testkit::{
  dilated,
  fault::WakeGate,
  memory::InMemoryDurableStateStore,
  state_kit::{DurableStateBehaviorTestKit, SerializationSettings},
};
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::actor_test_kit::{ActorTestKit, TestKitCommand};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  effector::PATIENCE,
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver},
  state_sourced_effector::{now, InStore},
};

const SPEC: &str = "../../persistence-testkit/bundle/specs/interface/durable_state_behavior_test_kit_contract.qnt";
/// The runs of the contract, each with its number of states.
const RUNS: [(&str, usize); 7] = [
  ("commandTest", 5),
  ("restartTest", 6),
  ("clearTest", 5),
  ("createAgainTest", 5),
  ("openWriteTest", 5),
  ("clearOpenWriteTest", 7),
  ("createAgainOpenWriteTest", 5),
];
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

type Upserted<'a> = Pin<Box<dyn Future<Output = Result<(), DurableStateError>> + Send + 'a>>;

/// The store of the test kit, which also counts the upserts that it has answered.
#[derive(Clone, Default)]
struct CountingStore {
  memory: Arc<InMemoryDurableStateStore>,
  answered: Arc<AtomicUsize>,
}

impl DurableStateStorePort for CountingStore {
  type DeleteFuture<'a> = <InMemoryDurableStateStore as DurableStateStorePort>::DeleteFuture<'a>;
  type GetFuture<'a> = <InMemoryDurableStateStore as DurableStateStorePort>::GetFuture<'a>;
  type UpsertFuture<'a> = Upserted<'a>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    self.memory.get_object(persistence_id)
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    let write = self.memory.upsert_object(record);
    Box::pin(async move {
      let answer = write.await;
      self.answered.fetch_add(1, Ordering::SeqCst);
      answer
    })
  }

  fn delete_object<'a>(&'a self, persistence_id: &'a str, expected_revision: Option<u64>) -> Self::DeleteFuture<'a> {
    self.memory.delete_object(persistence_id, expected_revision)
  }
}

/// A write that the store holds, and the state before it.
struct Held {
  gate: WakeGate,
  /// The state while the actor cannot answer, or `None` after a clear or in a new test kit.
  before: Option<i32>,
}

struct TestKitDriver<'a> {
  actors: &'a ActorTestKit,
  store: CountingStore,
  /// Of its own for each driver, because the drivers share the actor system.
  plugin_id: String,
  kit: Option<Kit<'a>>,
  /// The actor of the test kit, which the kit does not show.
  actor: Arc<Mutex<Option<ActorRef<Command>>>>,
  held: Option<Held>,
  returned: i32,
  reply: i32,
}

impl<'a> TestKitDriver<'a> {
  fn new(actors: &'a ActorTestKit) -> Self {
    static DRIVERS: AtomicUsize = AtomicUsize::new(0);
    let plugin_id = format!("driver{}.state", DRIVERS.fetch_add(1, Ordering::SeqCst));
    Self {
      actors,
      store: CountingStore::default(),
      plugin_id,
      kit: None,
      actor: Arc::default(),
      held: None,
      returned: 0,
      reply: 0,
    }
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
    let counter = DurableStateBehavior::new(ID, 0, handler).in_store(&self.plugin_id, &self.store).into_behavior();
    let started = self.actor.clone();
    let behavior: Behavior<Command> = Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
      *started.lock().expect("the actor") = Some(ctx.self_ref());
      counter.clone()
    });
    let settings = SerializationSettings::ENABLED.with_verify_commands(false).with_verify_equality(true);
    let kit = Kit::with_settings(self.actors, self.store.memory.clone(), behavior, settings);
    self.returned = kit.state();
    self.kit = Some(kit);
    self.overtake();
  }

  /// The actor from before a clear is gone or has another test kit, so the present one answers.
  fn overtake(&mut self) {
    if let Some(held) = &mut self.held {
      held.before = None;
    }
  }

  /// Sends a command as another actor would, and holds its write in the store.
  fn begin_write(&mut self) {
    let held = Held { gate: WakeGate::new(), before: Some(self.returned) };
    self.store.memory.arm_gate(held.gate.clone());
    let actor = self.actor.lock().expect("the actor").clone().expect("the actor has started");
    actor.tell(Command::Add);
    self.run_until("the write begins", || held.gate.is_parked());
    self.held = Some(held);
  }

  /// Lets the store answer, and waits until it has done so.
  fn end_write(&mut self) {
    let held = self.held.take().expect("the store holds a write");
    let answered = self.store.answered.load(Ordering::SeqCst);
    held.gate.release();
    self.run_until("the write ends", || self.store.answered.load(Ordering::SeqCst) > answered);
  }

  /// Runs the actors, which have no threads of their own, while a dispatcher ends the write.
  fn run_until(&self, what: &str, ready: impl Fn() -> bool) {
    let system = self.actors.system().classic().downgrade();
    let deadline = Instant::now() + dilated(PATIENCE);
    while !ready() {
      assert!(Instant::now() < deadline, "timed out before {what}");
      system.run_until_idle();
      thread::yield_now();
    }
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
    assert_eq!(now(self.store.memory.upsert_object(record)), Ok(()));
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
        self.overtake();
        self.returned = self.kit().state();
      },
      | "BeginWrite" => self.begin_write(),
      | "EndWrite" => {
        self.end_write();
        self.returned = self.kit().state();
      },
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    let before = self.held.as_ref().and_then(|held| held.before);
    Ok(Seen {
      count: before.unwrap_or_else(|| self.kit.as_ref().expect("a test kit").state()),
      revision: self.store.memory.stored_revision(ID),
      other: self.store.memory.stored_revision(OTHER) > 0,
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
      violates: ("aResultShowsTheStateAfterTheCommand", "runCommandWithReply"),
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
      edits: &[("restarted({ ...s, revision: 0, write: overtaken(s.write) })", "restarted(s)")],
      violates: ("aClearForgetsTheAggregate", "clear"),
      diverges: "clearTest step 3 Clear.count: expected 1, got 0",
    },
    Mutant {
      name: "BugNewKitKeepsTheStore",
      run: "createAgainTest",
      edits: &[("{ ...created(false), write", "{ ...created(state.other), write")],
      violates: ("aNewKitEmptiesTheStore", "createAgain"),
      diverges: "createAgainTest step 3 CreateAgain.other: expected true, got false",
    },
    Mutant {
      name: "BugOpenWriteUndoesTheClear",
      run: "clearOpenWriteTest",
      edits: &[("{ ...s, write: NoWrite, reply: 0 }", "{ ...s, write: NoWrite, reply: 0, revision: s.revision + 1 }")],
      violates: ("theActorAndTheStoreAgree", "endWrite"),
      diverges: "clearOpenWriteTest step 4 EndWrite.revision: expected 1, got 0",
    },
    Mutant {
      name: "BugOpenWriteReachesTheNewKit",
      run: "createAgainOpenWriteTest",
      edits: &[("{ ...s, write: NoWrite, reply: 0 }", "{ ...s, write: NoWrite, reply: 0, revision: s.revision + 1 }")],
      violates: ("theActorAndTheStoreAgree", "endWrite"),
      diverges: "createAgainOpenWriteTest step 3 EndWrite.revision: expected 1, got 0",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || TestKitDriver::new(&actors));
}
