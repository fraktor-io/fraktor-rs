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

//! Replays the contract of the expectations on both testkits of the persistence (#3780).
//!
//! A write reaches the persistent actor through threads that hand it on, and passes the plugin actor
//! to the storage. A busy neighbour works for longer than the assertion waits.

use std::{
  any::Any,
  panic::{catch_unwind, AssertUnwindSafe},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_persistence_testkit::{
  dilated,
  kit::{PersistenceTestKit, PersistenceTestKitPlugin, PersistenceTestKitSettings, SnapshotTestKit},
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize};

use crate::mbt_support_test::{pick, run_mbt, Walks};

const SPEC: &str = "../../persistence-testkit/bundle/specs/interface/persisted_expectation_contract.qnt";
const WRITER: &str = "writer";

/// How long an assertion waits for a write that comes.
const ENOUGH: Duration = Duration::from_millis(600);
/// The kit looks a second time and once more at the end, so that hand-offs that cost an interval
/// each are too many.
const INTERVAL: Duration = Duration::from_millis(300);
/// How long an assertion waits for a write that does not come.
const SHORT: Duration = Duration::from_millis(40);
const HAND_OFF: Duration = Duration::from_millis(5);

struct Write(usize);

/// Persists the number of each write as an event, or as a snapshot after an event.
struct Writer {
  snapshots: bool,
}

impl PersistentActorBehavior for Writer {
  fn persistence_id(&self) -> &str {
    WRITER
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    let Some(&Write(number)) = message.downcast_ref::<Write>() else { return Ok(()) };
    ctx.persist(Message::new(number.to_string()), move |writer, ctx, _event| {
      if writer.snapshots {
        ctx.save_snapshot(Message::new(number.to_string()));
      }
      Ok(())
    })
  }
}

/// Writes that go to the writer after some hand-offs.
struct Later {
  writes: Vec<usize>,
  hand_offs: usize,
}

/// Lets another thread hand the writes back to it, and gives them to the writer in the end.
struct Relay {
  writer: ActorRef,
}

impl Actor for Relay {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(Later { writes, hand_offs }) = message.downcast_ref::<Later>() else { return Ok(()) };
    let relay = context.self_ref();
    if *hand_offs == 0 {
      writes.iter().for_each(|&number| self.writer.tell(Write(number), relay.clone()));
      return Ok(());
    }
    let later = Later { writes: writes.clone(), hand_offs: hand_offs - 1 };
    thread::spawn(move || {
      thread::sleep(dilated(HAND_OFF));
      relay.tell(later, relay.no_sender());
    });
    Ok(())
  }
}

/// Works for the time it is told.
struct Busy;

impl Actor for Busy {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&work) = message.downcast_ref::<Duration>() {
      thread::sleep(work);
    }
    Ok(())
  }
}

/// The assertions of a testkit. Each returns the number of the last write that it received.
trait Kit: Sized {
  const NAME: &'static str;
  const SNAPSHOTS: bool;

  fn attach(spec: &FraktorSpec, settings: PersistenceTestKitSettings) -> Self;
  fn expect_next(&mut self, number: usize, max: Duration) -> String;
  fn expect_nothing(&self, max: Duration);
  fn receive(&mut self, count: usize, max: Duration) -> Vec<String>;
}

impl Kit for PersistenceTestKit {
  const NAME: &'static str = "PersistenceTestKit";
  const SNAPSHOTS: bool = false;

  fn attach(spec: &FraktorSpec, settings: PersistenceTestKitSettings) -> Self {
    Self::with_settings(spec.system(), settings).expect("the journal of the testkit")
  }

  fn expect_next(&mut self, number: usize, max: Duration) -> String {
    self.expect_next_persisted_with_timeout(WRITER, number.to_string(), max)
  }

  fn expect_nothing(&self, max: Duration) {
    self.expect_nothing_persisted_with_timeout(WRITER, max);
  }

  fn receive(&mut self, count: usize, max: Duration) -> Vec<String> {
    self.receive_persisted_with_timeout(WRITER, count, max)
  }
}

impl Kit for SnapshotTestKit {
  const NAME: &'static str = "SnapshotTestKit";
  const SNAPSHOTS: bool = true;

  fn attach(spec: &FraktorSpec, settings: PersistenceTestKitSettings) -> Self {
    Self::with_settings(spec.system(), settings).expect("the snapshot store of the testkit")
  }

  /// Asks for the type, because a snapshot that is expected by its value leaves the queue.
  fn expect_next(&mut self, _number: usize, max: Duration) -> String {
    self.expect_next_persisted_type_with_timeout(WRITER, max)
  }

  fn expect_nothing(&self, max: Duration) {
    self.expect_nothing_persisted_with_timeout(WRITER, max);
  }

  fn receive(&mut self, count: usize, max: Duration) -> Vec<String> {
    self.receive_persisted_with_timeout(WRITER, count, max)
  }
}

/// The answer to the last assertion. The position of the test shows in later answers.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Observed {
  #[serde(deserialize_with = "answer")]
  answer: String,
}

/// The name of an answer, with its number if it has one.
fn answer<'de, D: Deserializer<'de>>(from: D) -> Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Answer {
    tag: String,
    value: serde_json::Value,
  }
  let Answer { tag, value } = Answer::deserialize(from)?;
  Ok(if tag == "Received" {
    format!("{tag} {}", value.as_str().map_or_else(|| value.to_string(), str::to_owned))
  } else {
    tag
  })
}

struct Scene<K> {
  kit: K,
  relay: ActorRef,
  busy: ActorRef,
  written: usize,
  received: usize,
  last: Observed,
  spec: FraktorSpec,
}

impl<K: Kit> Scene<K> {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup());
    let mut spec = FraktorSpec::with_setup("PersistedExpectationReplay", setup);
    let kit = K::attach(&spec, PersistenceTestKitSettings::new().with_poll_interval(dilated(INTERVAL)));
    let system = spec.system_mut();
    let writer = system.actor_of(EventsourcedActor::props(|| Writer { snapshots: K::SNAPSHOTS }));
    let relay = system.actor_of(Props::new(move || Relay { writer: writer.clone() }));
    let busy = system.actor_of(Props::new(|| Busy));
    Self { kit, relay, busy, written: 0, received: 0, last: Observed { answer: "NotAsked".into() }, spec }
  }

  fn write(&mut self, count: usize, hand_offs: usize) {
    let writes = (self.written + 1..=self.written + count).collect();
    self.written += count;
    self.relay.tell(Later { writes, hand_offs }, self.spec.test_actor());
  }

  /// Makes one assertion. The kit panics when it does not hold.
  fn assert(&mut self, assertion: impl FnOnce(&mut K, usize) -> Option<String>) {
    let expected = self.received + 1;
    let answer = match catch_unwind(AssertUnwindSafe(|| assertion(&mut self.kit, expected))) {
      | Ok(Some(number)) => {
        self.received = number.parse().expect("the number of a write");
        format!("Received {number}")
      },
      | Ok(None) => "Quiet".into(),
      | Err(panic) if text(&*panic).contains("but expected None instead") => "Unexpected".into(),
      | Err(_) => "Failed".into(),
    };
    self.last = Observed { answer };
  }

  fn expect_next(&mut self, max: Duration) {
    self.assert(|kit, expected| Some(kit.expect_next(expected, max)));
  }

  fn receive(&mut self, count: usize, max: Duration) {
    self.assert(|kit, expected| {
      let numbers = kit.receive(count, max);
      let in_order = (expected..expected + count).map(|number| number.to_string());
      assert!(numbers.iter().cloned().eq(in_order), "received {numbers:?} from {expected}");
      numbers.last().cloned()
    });
  }

  fn expect_nothing(&mut self, max: Duration) {
    self.assert(|kit, _| {
      kit.expect_nothing(max);
      None
    });
  }
}

fn text(panic: &(dyn Any + Send)) -> &str {
  panic.downcast_ref::<String>().map(String::as_str).or_else(|| panic.downcast_ref::<&str>().copied()).unwrap_or("")
}

struct Testkit<K> {
  scene: Option<Scene<K>>,
}

impl<K: Kit> ReplayDriver for Testkit<K> {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &[] }
  }

  /// A broken version makes the call of the sound one.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action == "init" {
      self.scene = Some(Scene::new());
      return Ok(());
    }
    let scene = self.scene.as_mut().expect("a walk begins with init");
    match action {
      | "expectNextOfArriving" => {
        scene.write(1, pick(step, "handOffs"));
        scene.expect_next(ENOUGH);
      },
      | "mutantHandOffsUseTheTime" => {
        scene.write(1, 3);
        scene.expect_next(ENOUGH);
      },
      | "expectNextBesideBusyActor" => {
        scene.busy.tell(dilated(ENOUGH) * 5 / 4, scene.spec.test_actor());
        scene.write(1, pick(step, "handOffs"));
        scene.expect_next(ENOUGH);
      },
      | "mutantBusyActorUsesTheTime" => {
        scene.busy.tell(dilated(ENOUGH) * 5 / 4, scene.spec.test_actor());
        scene.write(1, 1);
        scene.expect_next(ENOUGH);
      },
      | "expectNextOfStored" => scene.expect_next(ENOUGH),
      | "expectNextOfNone" => scene.expect_next(SHORT),
      | "receiveArriving" => {
        let count = pick(step, "count");
        scene.write(count, pick(step, "handOffs"));
        scene.receive(count, ENOUGH);
      },
      | "receiveTooMany" | "mutantFailureMovesThePosition" => {
        scene.write(1, 0);
        scene.receive(2, SHORT);
      },
      | "expectNothing" => scene.expect_nothing(if scene.written == scene.received { SHORT } else { ENOUGH }),
      | "expectNothingWhileOneArrives" => {
        scene.write(1, pick(step, "handOffs"));
        scene.expect_nothing(ENOUGH);
      },
      | "mutantMissesALateWrite" => {
        scene.write(1, 1);
        scene.expect_nothing(ENOUGH);
      },
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.scene.as_ref().expect("a walk begins with init").last.clone())
  }
}

impl<K: Kit> Driver for Testkit<K> {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl<K: Kit> State<Testkit<K>> for Observed {
  fn from_driver(driver: &Testkit<K>) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// The walks are few and short, because the assertions wait on the real time.
fn follow<K: Kit>(step: &str) -> Result<usize, String> {
  run_mbt(SPEC, &Walks { step, count: 8, steps: 8 }, Testkit::<K> { scene: None })
}

fn keeps_the_contract<K: Kit>() {
  let states = follow::<K>("step").unwrap_or_else(|difference| panic!("{}: {difference}", K::NAME));
  let live = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Live;
  assert!(states > if live { 60 } else { 30 }, "{}: replayed only {states} states", K::NAME);
}

/// A lost position shows in a later assertion, the other broken versions in their own.
fn leaves_the_broken_contracts<K: Kit>() {
  let versions: [(&str, &str, &[&str]); 4] = [
    ("mutantHandOffsUseTheTime", " mutantHandOffsUseTheTime.answer", &[r#"expected "Failed", got "Received "#]),
    ("mutantBusyActorUsesTheTime", " mutantBusyActorUsesTheTime.answer", &[r#"expected "Failed", got "Received "#]),
    (
      "mutantFailureMovesThePosition",
      ".answer",
      &[r#"expected "Quiet", got "Unexpected""#, r#"expected "Failed", got "Received "#, r#"expected "Received "#],
    ),
    ("mutantMissesALateWrite", " mutantMissesALateWrite.answer", &[r#"expected "Quiet", got "Unexpected""#]),
  ];
  for (broken, action, answers) in versions {
    let difference = follow::<K>(&format!("{broken}Step")).expect_err(broken);
    let named = difference.contains(action) && answers.iter().any(|answer| difference.contains(answer));
    assert!(named, "{} leaves {broken} elsewhere: {difference}", K::NAME);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn testkits_answer_an_expectation_like_the_contract() {
  keeps_the_contract::<PersistenceTestKit>();
  keeps_the_contract::<SnapshotTestKit>();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn testkits_leave_each_broken_contract_where_it_differs() {
  leaves_the_broken_contracts::<PersistenceTestKit>();
  leaves_the_broken_contracts::<SnapshotTestKit>();
}
