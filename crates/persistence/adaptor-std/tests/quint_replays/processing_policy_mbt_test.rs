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

//! Replays the contract of the processing policies on the actor-backed journal and snapshot store of
//! the testkit (#2800).
//!
//! A persistent actor writes and deletes, so each operation passes the plugin actor and its storage.
//! A policy that another thread sets during a write is set while the active counted policy looks at
//! that write, which is before its count goes down.

use std::{
  sync::{Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  pattern::circuit_breaker::config::CircuitBreakerSettings,
};
use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::PersistenceSetup,
  journal::{
    protocol::{DeleteMessagesFailure, DeleteMessagesSuccess},
    JournalSettings,
  },
  snapshot::{
    protocol::{
      delete_many::{DeleteSnapshotsFailure, DeleteSnapshotsSuccess},
      SaveSnapshotFailure, SaveSnapshotSuccess,
    },
    SnapshotStoreSettings,
  },
};
use fraktor_persistence_testkit::kit::{
  JournalOperation, PersistenceTestKit, PersistenceTestKitPlugin, ProcessingPolicy, ProcessingResult,
  SnapshotOperation, SnapshotTestKit, SnapshotTestKitPlugin, TestKitError,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize};

use crate::mbt_support_test::{pick, run_mbt, Walks};

const SPEC: &str = "../../persistence-testkit/bundle/specs/interface/persistence_processing_policy_contract.qnt";
const CUSTOM: &str = "refused by the custom policy";
const NO_COUNTED_POLICY: &str = "NoCountedPolicy";
const COUNTED: &str = "refused by counted policy ";

enum Command {
  Write,
  Delete,
}

/// How an operation ended: the cause of its refusal, or `None`.
#[derive(Clone)]
struct Ended(Option<String>);

/// Writes events to the journal, or snapshots to the snapshot store.
struct Writer {
  snapshots: bool,
  reply_to: ActorRef,
}

impl Writer {
  fn report(&self, cause: Option<String>) {
    self.reply_to.tell(Ended(cause), self.reply_to.no_sender());
  }
}

impl PersistentActorBehavior for Writer {
  fn persistence_id(&self) -> &str {
    "writer"
  }

  fn receive_recover(
    &mut self,
    _ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::RecoveryCompleted) {
      self.report(None);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    match (message.downcast_ref::<Command>(), self.snapshots) {
      | (Some(Command::Write), true) => ctx.save_snapshot(Message::new("state".to_owned())),
      | (Some(Command::Write), false) => ctx.persist(Message::new("event".to_owned()), |writer, _ctx, _event| {
        writer.report(None);
        Ok(())
      })?,
      | (Some(Command::Delete), true) => ctx.delete_snapshots(SnapshotSelectionCriteria::LATEST),
      | (Some(Command::Delete), false) => ctx.delete_messages(ctx.last_sequence_nr()),
      | (None, _) => {
        if message.is::<SaveSnapshotSuccess>()
          || message.is::<DeleteSnapshotsSuccess>()
          || message.is::<DeleteMessagesSuccess>()
        {
          self.report(None);
        } else if let Some(failure) = message.downcast_ref::<SaveSnapshotFailure>() {
          self.report(Some(failure.cause.to_string()));
        } else if let Some(failure) = message.downcast_ref::<DeleteSnapshotsFailure>() {
          self.report(Some(failure.cause.to_string()));
        } else if let Some(failure) = message.downcast_ref::<DeleteMessagesFailure>() {
          self.report(Some(failure.cause.to_string()));
        }
      },
    }
    Ok(())
  }

  fn on_persist_rejected(
    &mut self,
    _: &mut CommandContext<'_, '_, Self>,
    cause: &ActorError,
    _event: &Message,
    _sequence_nr: u64,
  ) {
    self.report(Some(cause.to_string()));
  }
}

/// What another thread does during the next write.
type Meanwhile = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

fn let_the_other_thread_run(meanwhile: &Meanwhile) {
  let other = meanwhile.lock().expect("what happens meanwhile").take();
  if let Some(other) = other {
    thread::spawn(other).join().expect("the other thread ends");
  }
}

/// A testkit whose storage a [`Writer`] uses.
trait Kit: Send + Sync + Sized + 'static {
  const NAME: &'static str;
  const SNAPSHOTS: bool;

  fn attach(spec: &FraktorSpec) -> Self;
  fn add_counted(&self, limit: usize, cause: TestKitError, meanwhile: Meanwhile);
  fn set_custom(&self);
  fn reset(&self);
}

/// Refuses every operation.
struct RefuseAll;

impl ProcessingPolicy<JournalOperation> for RefuseAll {
  fn try_process(&self, _persistence_id: &str, _operation: &JournalOperation) -> ProcessingResult {
    ProcessingResult::Reject(TestKitError::custom(CUSTOM))
  }
}

impl ProcessingPolicy<SnapshotOperation> for RefuseAll {
  fn try_process(&self, _persistence_id: &str, _operation: &SnapshotOperation) -> ProcessingResult {
    ProcessingResult::StorageFailure(TestKitError::custom(CUSTOM))
  }
}

impl Kit for PersistenceTestKit {
  const NAME: &'static str = "PersistenceTestKit";
  const SNAPSHOTS: bool = false;

  fn attach(spec: &FraktorSpec) -> Self {
    Self::new(spec.system()).expect("the journal of the testkit")
  }

  /// Rejects, because a failed write would stop the writer.
  fn add_counted(&self, limit: usize, cause: TestKitError, meanwhile: Meanwhile) {
    let is_write = move |_: &str, operation: &JournalOperation| {
      let_the_other_thread_run(&meanwhile);
      matches!(operation, JournalOperation::WriteEvents(_))
    };
    self.reject_next_n_ops_cond_with(is_write, limit, cause);
  }

  fn set_custom(&self) {
    self.with_policy(Arc::new(RefuseAll));
  }

  fn reset(&self) {
    self.reset_policy();
  }
}

impl Kit for SnapshotTestKit {
  const NAME: &'static str = "SnapshotTestKit";
  const SNAPSHOTS: bool = true;

  fn attach(spec: &FraktorSpec) -> Self {
    Self::new(spec.system()).expect("the snapshot store of the testkit")
  }

  fn add_counted(&self, limit: usize, cause: TestKitError, meanwhile: Meanwhile) {
    let is_write = move |_: &str, operation: &SnapshotOperation| {
      let_the_other_thread_run(&meanwhile);
      matches!(operation, SnapshotOperation::WriteSnapshot { .. })
    };
    self.fail_next_n_ops_cond_with(is_write, limit, cause);
  }

  fn set_custom(&self) {
    self.with_policy(Arc::new(RefuseAll));
  }

  fn reset(&self) {
    self.reset_policy();
  }
}

/// The answer to the last operation. The other fields of the model show in later answers only.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Observed {
  #[serde(deserialize_with = "tag")]
  answer: String,
  refuser: usize,
}

/// The name of a constructor without arguments.
fn tag<'de, D: Deserializer<'de>>(from: D) -> Result<String, D::Error> {
  #[derive(Deserialize)]
  struct Constructor {
    tag: String,
  }
  Constructor::deserialize(from).map(|constructor| constructor.tag)
}

impl Observed {
  fn new(answer: &str, refuser: usize) -> Self {
    Self { answer: answer.to_owned(), refuser }
  }

  fn of(cause: Option<&str>) -> Self {
    match cause {
      | None => Self::new("Accepted", 0),
      | Some(cause) if cause.contains(CUSTOM) => Self::new("RefusedByCustom", 0),
      | Some(cause) => {
        let (_, id) = cause.split_once(COUNTED).unwrap_or_else(|| panic!("no policy refuses with `{cause}`"));
        let digits: String = id.chars().take_while(char::is_ascii_digit).collect();
        Self::new("RefusedByCounted", digits.parse().expect("the number of a counted policy"))
      },
    }
  }
}

/// The plugins of the testkit. No walk refuses enough operations to open a circuit breaker, which
/// would answer in place of a policy.
fn plugins() -> PersistenceSetup {
  let breaker = CircuitBreakerSettings::new(1000, Duration::from_secs(10), Duration::from_secs(30));
  let journal = JournalSettings::new().with_circuit_breaker(breaker);
  let store = SnapshotStoreSettings::new().with_circuit_breaker(breaker);
  PersistenceTestKitPlugin::persistence_setup()
    .with_plugin(PersistenceTestKitPlugin::PLUGIN_ID, PersistenceTestKitPlugin::plugin_settings_with_journal(journal))
    .with_plugin(SnapshotTestKitPlugin::PLUGIN_ID, SnapshotTestKitPlugin::plugin_settings_with_store(store))
}

struct Scene<K> {
  kit: Arc<K>,
  writer: ActorRef,
  answers: TestProbe,
  meanwhile: Meanwhile,
  added: usize,
  last: Observed,
  _spec: FraktorSpec,
}

impl<K: Kit> Scene<K> {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().with_setup(plugins());
    let mut spec = FraktorSpec::with_setup("ProcessingPolicyReplay", setup);
    let kit = Arc::new(K::attach(&spec));
    let mut answers = TestProbe::new(spec.system_mut());
    let reply_to = answers.ref_handle();
    let writer = spec
      .system_mut()
      .actor_of(EventsourcedActor::props(move || Writer { snapshots: K::SNAPSHOTS, reply_to: reply_to.clone() }));
    assert!(answers.expect_msg_type::<Ended>().0.is_none(), "the writer recovers");
    Self {
      kit,
      writer,
      answers,
      meanwhile: Meanwhile::default(),
      added: 0,
      last: Observed::new("NotAsked", 0),
      _spec: spec,
    }
  }

  /// Adds the next counted policy, now or when the returned call is made.
  fn next_counted(&mut self, limit: usize) -> impl FnOnce() + Send + 'static {
    self.added += 1;
    let (kit, meanwhile) = (Arc::clone(&self.kit), Arc::clone(&self.meanwhile));
    let cause = TestKitError::custom(format!("{COUNTED}{}", self.added));
    move || kit.add_counted(limit, cause, meanwhile)
  }

  fn install(&mut self, install: impl FnOnce()) {
    install();
    self.last = Observed::new("NotAsked", 0);
  }

  fn ask(&mut self, command: Command) {
    self.writer.tell(command, self.writer.no_sender());
    let Ended(cause) = self.answers.expect_msg_type::<Ended>();
    self.last = Observed::of(cause.as_deref());
  }

  /// Writes while another thread does `other`. In the model a counted policy is active then. Without
  /// one the answer is [`NO_COUNTED_POLICY`], which no step of the model gives.
  fn write_while(&mut self, other: impl FnOnce() + Send + 'static) {
    *self.meanwhile.lock().expect("what happens meanwhile") = Some(Box::new(other));
    self.ask(Command::Write);
    let not_run = self.meanwhile.lock().expect("what happens meanwhile").take();
    if not_run.is_some() {
      self.last = Observed::new(NO_COUNTED_POLICY, 0);
    }
  }
}

struct Storage<K> {
  scene: Option<Scene<K>>,
}

impl<K: Kit> ReplayDriver for Storage<K> {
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
    let kit = Arc::clone(&scene.kit);
    match action {
      | "addCounted" => {
        let add = scene.next_counted(pick(step, "limit"));
        scene.install(add);
      },
      | "mutantIgnoresZero" => {
        let add = scene.next_counted(0);
        scene.install(add);
      },
      | "setCustom" => scene.install(|| kit.set_custom()),
      | "resetPolicy" => scene.install(|| kit.reset()),
      | "write" | "mutantForgetsPrevious" | "mutantKeepsCount" => scene.ask(Command::Write),
      | "delete" | "mutantAsksPrevious" => scene.ask(Command::Delete),
      | "writeWhileCountedIsAdded" => {
        let add = scene.next_counted(pick(step, "limit"));
        scene.write_while(add);
      },
      | "writeWhileCustomIsSet" | "mutantKeepsReplacement" => scene.write_while(move || kit.set_custom()),
      | "writeWhileReset" => scene.write_while(move || kit.reset()),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.scene.as_ref().expect("a walk begins with init").last.clone())
  }
}

impl<K: Kit> Driver for Storage<K> {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl<K: Kit> State<Storage<K>> for Observed {
  fn from_driver(driver: &Storage<K>) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn follow<K: Kit>(step: &str) -> Result<usize, String> {
  run_mbt(SPEC, &Walks { step, count: 60, steps: 15 }, Storage::<K> { scene: None })
}

fn keeps_the_contract<K: Kit>() {
  let states = follow::<K>("step").unwrap_or_else(|difference| panic!("{}: {difference}", K::NAME));
  let live = ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Live;
  assert!(states > if live { 600 } else { 300 }, "{}: replayed only {states} states", K::NAME);
}

/// Each broken version shows in the first answer that the policy it leaves active gets wrong.
fn leaves_the_broken_contracts<K: Kit>() {
  const LATER: &[&str] = &[" write", " delete", " mutant"];
  let versions: [(&str, &[&str], &[&str]); 5] = [
    ("mutantKeepsReplacement", LATER, &[r#"expected "RefusedByCustom", got "#]),
    ("mutantForgetsPrevious", LATER, &[r#"expected "Accepted", got "RefusedByCustom""#]),
    (
      "mutantKeepsCount",
      LATER,
      &[
        r#"expected "RefusedByCounted", got "#,
        r#"expected "Accepted", got "RefusedByCustom""#,
        r#"got "NoCountedPolicy""#,
        "refuser: expected ",
      ],
    ),
    ("mutantIgnoresZero", LATER, &[r#"expected "RefusedByCustom", got "Accepted""#]),
    ("mutantAsksPrevious", &[" mutantAsksPrevious.answer"], &[r#"expected "RefusedByCustom", got "Accepted""#]),
  ];
  for (broken, actions, answers) in versions {
    let difference = follow::<K>(&format!("{broken}Step")).expect_err(broken);
    let named = |names: &[&str]| names.iter().any(|name| difference.contains(name));
    assert!(named(actions) && named(answers), "{} leaves {broken} elsewhere: {difference}", K::NAME);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn testkit_storages_ask_their_policies_like_the_contract() {
  keeps_the_contract::<PersistenceTestKit>();
  keeps_the_contract::<SnapshotTestKit>();
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn testkit_storages_leave_each_broken_contract_where_it_differs() {
  leaves_the_broken_contracts::<PersistenceTestKit>();
  leaves_the_broken_contracts::<SnapshotTestKit>();
}
