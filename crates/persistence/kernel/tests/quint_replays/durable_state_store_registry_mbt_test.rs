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

//! Replays which durable state store a caller gets, and what the store keeps.
//!
//! The registry, its handles and the serialization of the actor system are the real ones. Each
//! settings value makes a store that keeps records in memory and tells its path when it is read.

use std::{
  collections::BTreeMap,
  future::{ready, Ready},
  sync::{Arc, Mutex},
  task::Waker,
};

use fraktor_actor_kernel::kernel::{
  actor::{extension::ExtensionError, setup::ActorSystemSetup},
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_domain::DurableStateRevision;
use fraktor_persistence_kernel::{
  drive,
  durable_state::DurableStateStore,
  extension::{DurableStateStoreRegistry, DurableStateStoreSettings, PersistenceSetup, PluginLookupError},
};
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  PortFuture,
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};
use serde_json::to_value;

use crate::mbt_support_test::{assert_rejects_run_mutants, pick, replay_cached, replay_cached_runs, replay_mbt};

const SPEC: &str = "specs/interface/durable_state_store_registry_contract.qnt";

const ID: &str = "cart";

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum DefaultPlugin {
  NoDefault,
  DefaultInSystem,
  DefaultOnlyAtRuntime,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum PluginId {
  Unnamed,
  InSystem,
  OnlyAtRuntime,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Configuration {
  SystemOnly,
  WithRuntime,
  WithBrokenRuntime,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(tag = "tag")]
enum PluginPath {
  SystemPath,
  RuntimePath,
}

impl PluginPath {
  const fn name(self) -> &'static str {
    match self {
      | Self::SystemPath => "store1.state",
      | Self::RuntimePath => "store2.state",
    }
  }

  fn of(name: &str) -> Self {
    let named = [Self::SystemPath, Self::RuntimePath].into_iter().find(|path| path.name() == name);
    named.unwrap_or_else(|| panic!("no path is called {name}"))
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag")]
enum Origin {
  #[default]
  NotCreated,
  FromSystem,
  FromRuntime,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotAsked,
  DefaultNotDefined,
  NotConfigured(PluginPath),
  CreationFailed,
  Found(PluginPath),
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct Object {
  value: i64,
  revision: u64,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
struct Slot {
  store: Origin,
  creations: u64,
  object: Object,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Observation {
  default_plugin: DefaultPlugin,
  system: Slot,
  runtime: Slot,
  answer: Answer,
  loaded: Object,
}

type Records = Arc<Mutex<(Option<DurableStateRecord>, u64)>>;

/// What the settings have made below one path.
#[derive(Default)]
struct Created {
  origin: Origin,
  creations: u64,
  records: Records,
}

#[derive(Default)]
struct Stores {
  created: BTreeMap<PluginPath, Created>,
  last_read: Option<PluginPath>,
}

type SharedStores = Arc<Mutex<Stores>>;

/// A store that keeps the record of one persistence ID.
struct Store {
  path: PluginPath,
  records: Records,
  stores: SharedStores,
}

impl Store {
  fn change(&self, revision: u64, record: Option<DurableStateRecord>) {
    let mut stored = self.records.lock().unwrap();
    assert_eq!(revision, stored.1 + 1, "the revision of a write");
    *stored = (record, revision);
  }
}

impl DurableStateStorePort for Store {
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    assert_eq!(persistence_id, ID);
    self.stores.lock().unwrap().last_read = Some(self.path);
    ready(Ok(self.records.lock().unwrap().clone()))
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    assert_eq!((record.persistence_id.as_str(), record.tag.as_str(), record.timestamp_millis), (ID, "tag", 25));
    self.change(record.revision, Some(record));
    ready(Ok(()))
  }

  fn delete_object<'a>(&'a self, persistence_id: &'a str, expected_revision: Option<u64>) -> Self::DeleteFuture<'a> {
    assert_eq!(persistence_id, ID);
    self.change(expected_revision.expect("a checked deletion"), None);
    ready(Ok(()))
  }
}

/// Settings that note in `stores` what they make.
fn settings(stores: &SharedStores, origin: Origin) -> DurableStateStoreSettings {
  let stores = Arc::clone(stores);
  DurableStateStoreSettings::new(move |_, path| {
    let path = PluginPath::of(path);
    let records = Records::default();
    let mut noted = stores.lock().unwrap();
    let created = noted.created.entry(path).or_default();
    *created = Created { origin, creations: created.creations + 1, records: Arc::clone(&records) };
    if origin == Origin::Failed {
      return Err(ExtensionError::new("ClassNotFoundException", path.name()));
    }
    Ok(Store { path, records, stores: Arc::clone(&stores) })
  })
}

fn done<T>(call: impl PortFuture<Output = T>) -> T {
  drive(call, Waker::noop(), || Err("the store answers at once")).expect("an answer")
}

struct Walk {
  spec: FraktorSpec,
  stores: SharedStores,
  default_plugin: DefaultPlugin,
  /// Every handle that a lookup has returned.
  handles: BTreeMap<PluginPath, KernelArc<DurableStateStore>>,
  answer: Answer,
  loaded: Object,
}

impl Walk {
  fn start(default_plugin: DefaultPlugin) -> Self {
    let stores = SharedStores::default();
    let setup = PersistenceSetup::new()
      .with_durable_state_store(PluginPath::SystemPath.name(), settings(&stores, Origin::FromSystem));
    let setup = match default_plugin {
      | DefaultPlugin::NoDefault => setup,
      | DefaultPlugin::DefaultInSystem => setup.with_default_state_store(PluginPath::SystemPath.name()),
      | DefaultPlugin::DefaultOnlyAtRuntime => setup.with_default_state_store(PluginPath::RuntimePath.name()),
    };
    let spec = FraktorSpec::with_setup("StoreRegistry", ActorSystemSetup::empty().with_setup(setup));
    Self { spec, stores, default_plugin, handles: BTreeMap::new(), answer: Answer::NotAsked, loaded: Object::default() }
  }

  fn look_up(&mut self, id: PluginId, configuration: Configuration) {
    let id = match id {
      | PluginId::Unnamed => "",
      | PluginId::InSystem => PluginPath::SystemPath.name(),
      | PluginId::OnlyAtRuntime => PluginPath::RuntimePath.name(),
    };
    let given = match configuration {
      | Configuration::SystemOnly => None,
      | Configuration::WithRuntime => Some(settings(&self.stores, Origin::FromRuntime)),
      | Configuration::WithBrokenRuntime => Some(settings(&self.stores, Origin::Failed)),
    };
    let registry = DurableStateStoreRegistry::get(&self.spec.system().downgrade()).expect("the registry");
    self.answer = match registry.durable_state_store_for_with_config(id, given.as_ref()) {
      | Ok(handle) => Answer::Found(self.path_of(handle)),
      | Err(error) => {
        let answer = answer_of(&error);
        assert_eq!(error.to_string(), text_of(answer));
        answer
      },
    };
  }

  /// The path of the store behind `handle`, which every lookup of that path has to return.
  fn path_of(&mut self, handle: KernelArc<DurableStateStore>) -> PluginPath {
    done(handle.get_object(ID)).expect("a stored text");
    let path = self.stores.lock().unwrap().last_read.take().expect("a store was read");
    let known = self.handles.entry(path).or_insert_with(|| KernelArc::clone(&handle));
    assert!(KernelArc::ptr_eq(known, &handle), "{path:?} has one handle");
    path
  }

  fn found(&self) -> &DurableStateStore {
    match self.answer {
      | Answer::Found(path) => &self.handles[&path],
      | other => panic!("no store was found: {other:?}"),
    }
  }

  fn load(&self) -> Object {
    let (message, revision) = done(self.found().get_object(ID)).expect("a stored text");
    let value = message.map_or(0, |message| {
      message.downcast_ref::<String>().expect("the text that was written").parse().expect("a number")
    });
    Object { value, revision }
  }

  fn next_revision(&self) -> DurableStateRevision {
    DurableStateRevision::new(self.load().revision + 1)
  }

  fn upsert(&self, value: i64) {
    let written =
      self.found().upsert_object(ID.into(), self.next_revision(), Message::new(value.to_string()), "tag".into(), 25);
    done(written).expect("a write");
  }

  fn slot(&self, path: PluginPath) -> Slot {
    let stores = self.stores.lock().unwrap();
    stores.created.get(&path).map_or_else(Slot::default, |created| {
      let (record, revision) = created.records.lock().unwrap().clone();
      let text = record.map_or_else(|| "0".into(), |record| String::from_utf8(record.payload).expect("a text"));
      let object = Object { value: text.parse().expect("a number"), revision };
      Slot { store: created.origin, creations: created.creations, object }
    })
  }
}

fn answer_of(error: &PluginLookupError) -> Answer {
  match error {
    | PluginLookupError::DefaultDurableStateStoreNotConfigured => Answer::DefaultNotDefined,
    | PluginLookupError::ConfigurationNotFound { config_path, .. } => {
      Answer::NotConfigured(PluginPath::of(config_path))
    },
    | PluginLookupError::Extension(_) => Answer::CreationFailed,
    | other => panic!("not an answer of the registry: {other}"),
  }
}

/// The text of a refusal (`DurableStateStoreRegistry.scala:66,77`, `Persistence.scala:188-199`).
fn text_of(answer: Answer) -> String {
  match answer {
    | Answer::DefaultNotDefined => {
      "Default DurableStateStore plugin is not configured, see 'reference.conf'".to_owned()
    },
    | Answer::NotConfigured(path) => {
      format!("DurableStateStore plugin [{}] configuration doesn't exist.", path.name())
    },
    | Answer::CreationFailed => {
      ExtensionError::new("ClassNotFoundException", PluginPath::RuntimePath.name()).to_string()
    },
    | Answer::NotAsked | Answer::Found(_) => panic!("{answer:?} is no refusal"),
  }
}

#[derive(Default)]
struct RegistryDriver(Option<Walk>);

impl ReplayDriver for RegistryDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      self.0 = Some(Walk::start(pick(step, "defaultPlugin")));
      return Ok(());
    }
    let walk = self.0.as_mut().expect("a walk begins with Start");
    match step.action_taken() {
      | "Lookup" => walk.look_up(pick(step, "id"), pick(step, "configuration")),
      | "Upsert" => walk.upsert(pick(step, "value")),
      | "Delete" => done(walk.found().delete_object(ID, walk.next_revision())).expect("a deletion"),
      | "Load" => walk.loaded = walk.load(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let walk = self.0.as_ref().expect("a walk begins with Start");
    Ok(Observation {
      default_plugin: walk.default_plugin,
      system: walk.slot(PluginPath::SystemPath),
      runtime: walk.slot(PluginPath::RuntimePath),
      answer: walk.answer,
      loaded: walk.loaded,
    })
  }
}

impl Driver for RegistryDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<RegistryDriver> for Observation {
  fn from_driver(driver: &RegistryDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

/// Each run of the contract with its number of states.
const RUNS: &[(&str, usize)] = &[
  ("defaultPluginTest", 3),
  ("undefinedDefaultTest", 4),
  ("missingDefaultTest", 5),
  ("firstConfigurationWinsTest", 4),
  ("failureIsKeptTest", 4),
  ("isolatedStoresTest", 9),
  ("writtenObjectsTest", 7),
];

/// Each run that breaks one rule of the contract, with the first field in which the registry differs.
const BROKEN_RUNS: &[(&str, &str)] = &[
  (
    "mutantLastConfigurationWinsTest",
    r#"step 2 Lookup.system: expected {"creations":2,"object":{"revision":0,"value":0},"store":{"tag":"FromRuntime"}}, got {"creations":1,"object":{"revision":0,"value":0},"store":{"tag":"FromSystem"}}"#,
  ),
  (
    "mutantFailureIsTriedAgainTest",
    r#"step 2 Lookup.answer: expected {"tag":"Found","value":{"tag":"RuntimePath"}}, got {"tag":"CreationFailed"}"#,
  ),
  (
    "mutantRuntimeDefinesTheDefaultTest",
    r#"step 1 Lookup.answer: expected {"tag":"Found","value":{"tag":"RuntimePath"}}, got {"tag":"NotConfigured","value":{"tag":"RuntimePath"}}"#,
  ),
  (
    "mutantCreatedStoreNeedsNoConfigurationTest",
    r#"step 2 Lookup.answer: expected {"tag":"Found","value":{"tag":"RuntimePath"}}, got {"tag":"NotConfigured","value":{"tag":"RuntimePath"}}"#,
  ),
  (
    "mutantUndefinedDefaultIsAPathTest",
    r#"step 1 Lookup.answer: expected {"tag":"NotConfigured","value":{"tag":"SystemPath"}}, got {"tag":"DefaultNotDefined"}"#,
  ),
  (
    "mutantStoresShareTheirObjectsTest",
    r#"step 2 Upsert.runtime: expected {"creations":0,"object":{"revision":1,"value":1},"store":{"tag":"NotCreated"}}, got {"creations":0,"object":{"revision":0,"value":0},"store":{"tag":"NotCreated"}}"#,
  ),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn durable_state_store_registry_replays_the_runs() {
  replay_mbt(SPEC, RUNS, RegistryDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn durable_state_store_registry_rejects_each_broken_contract() {
  assert_rejects_run_mutants(SPEC, BROKEN_RUNS, RegistryDriver::default);
}

#[test]
fn durable_state_store_registry_matches_the_cached_runs() {
  replay_cached_runs(SPEC, RUNS, RegistryDriver::default);
}

#[test]
fn durable_state_store_registry_rejects_each_cached_broken_run() {
  for (run, divergence) in BROKEN_RUNS {
    let replayed = replay_cached(SPEC, run, RegistryDriver::default());
    assert_eq!(replayed, Err(format!("{run} {divergence}")));
  }
}

#[test]
fn every_observed_field_is_compared() {
  let driver = RegistryDriver(Some(Walk::start(DefaultPlugin::NoDefault)));
  let observed = to_value(driver.observe_state().unwrap()).unwrap();
  assert_eq!(observed.as_object().unwrap().len(), 5);
}
