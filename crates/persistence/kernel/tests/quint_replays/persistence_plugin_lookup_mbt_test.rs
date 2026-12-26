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

//! Replays which journal and which snapshot store an actor gets (#2587).
//!
//! The contract also says what counts when a caller brings a configuration of its
//! own. The extension does not take one yet, so the walks leave it out
//! ([`WITHOUT_OWN_CONFIGURATION`]), and with it the broken versions that only differ
//! there, the two about the fallback sections among them. `lookupBugCreatesASecond`
//! is left out, too: the extension cannot be made to create a second plugin.
//!
//! The test stands in for:
//!
//! - The fallback sections. `Plugin.property` is the value that a plugin gets after the fallback.
//!   [`SECTIONS`] has that value, so the replay shows that the plugin of the right path is created,
//!   and not how a fallback is merged. (`NO_STORE` is overridden in [`SECTIONS`] so the probe actor
//!   reports `property = 6`.)

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    extension::ExtensionError,
    logging::{LogEvent, Warning},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, EventAdapters, ReadEventAdapter, WriteEventAdapter},
  extension::{Persistence, PersistenceSetup, PluginLookupError, PluginSettings},
};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{pick, run_mbt, Walks};

const SPEC: &str = "../bundle/specs/interface/persistence_plugin_lookup_contract.qnt";
const WITHOUT_OWN_CONFIGURATION: (&str, &str) =
  ("pure val Givens = Set(NoSection, having(1, 2, 3), having(0, 0, 4))", "pure val Givens = Set(NoSection)");

const NO_STORE: &str = "pekko.persistence.no-snapshot-store";
/// The class of every event, whatever its type.
const ANY_EVENT: &str = "java.lang.Object";
/// A class or an adapter that does not exist.
const WRONG: i64 = 9;

/// The section of a path, by the keys that the contract looks at.
struct Section {
  path: &'static str,
  kind: &'static str,
  class: i64,
  adapters: i64,
  /// With the value of the fallback section where the path has none. The settings
  /// of a plugin are Rust values here, which are complete when the setup gets them.
  property: i64,
}

const fn section(path: &'static str, kind: &'static str, class: i64, adapters: i64, property: i64) -> Section {
  Section { path, kind, class, adapters, property }
}

const SECTIONS: [Section; 6] = [
  section("journal", "journal", 1, 0, 1),
  section("adapted", "journal", 1, 1, 5),
  section("unusable", "journal", WRONG, 1, 5),
  section("misbound", "journal", 1, WRONG, 5),
  section("store", "store", 1, 0, 6),
  section(NO_STORE, "store", 1, 0, 6),
];

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Plugin {
  kind: String,
  path: String,
  adapters: i64,
  property: i64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Lookup {
  kind: String,
  id: String,
  how: String,
  plugin: i64,
  adapters: i64,
}

/// What the lookups of a walk have shown.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Shown {
  plugins: Vec<Plugin>,
  lookups: Vec<Lookup>,
  warnings: usize,
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Event;

/// An adapter that tells its number by its manifest.
struct Numbered(i64);

impl WriteEventAdapter for Numbered {
  fn manifest(&self, _: &Message) -> Result<String, ActorError> {
    Ok(self.0.to_string())
  }

  fn to_journal(&self, event: &Message) -> Result<Message, ActorError> {
    Ok(event.clone())
  }
}

impl ReadEventAdapter for Numbered {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok(vec![event.clone()])
  }
}

/// The number of the adapter that serves an event, or 0 for none.
fn number_of(adapters: &EventAdapters) -> i64 {
  let event = Message::new(Event);
  let manifest = adapters.for_event(&event).manifest(&event).expect("the manifest");
  if manifest.is_empty() {
    0
  } else {
    manifest.parse().expect("the number of an adapter")
  }
}

/// The last event of a step: whatever was logged before it has arrived when it does.
#[derive(Clone)]
struct StepOver;

type Created = Arc<Mutex<Vec<Plugin>>>;

impl Section {
  /// The settings of the plugin, which notes in `created` that it is created.
  fn settings(&self, created: &Created) -> PluginSettings {
    let created = Arc::clone(created);
    let (kind, class, property) = (self.kind, self.class, self.property);
    let plugin = PluginSettings::new(move |_, path| {
      if class == WRONG {
        return Err(ExtensionError::new("ClassNotFoundException", path));
      }
      created.lock().expect("the plugins").push(Plugin { kind: kind.into(), path: path.into(), adapters: 0, property });
      Ok(Props::new(|| Idle))
    });
    let number = self.adapters;
    match number {
      | 0 => plugin,
      | WRONG => plugin.with_event_adapters(EventAdapterSettings::new().with_binding(ANY_EVENT, ["missing"])),
      | _ => plugin.with_event_adapters(
        EventAdapterSettings::new()
          .with_adapter("numbered", move |_| Ok(EventAdapter::new(Numbered(number))))
          .with_binding(ANY_EVENT, ["numbered"]),
      ),
    }
  }
}

/// A system whose persistence plugins one thread looks up.
struct Walk {
  spec: FraktorSpec,
  created: Created,
  /// The actor of each plugin that a lookup has found, by its place in `created`.
  actors: Vec<(usize, ActorRef)>,
  shown: Shown,
}

impl Walk {
  fn start(init: &dyn StepView) -> Self {
    let created = Created::default();
    let ids = |name| pick::<Vec<String>>(init, name);
    let (journals, stores) = (ids("autoJournals"), ids("autoStores"));
    let setup = PersistenceSetup::new()
      .with_default_journal(&pick::<String>(init, "journal"))
      .with_default_snapshot_store(&pick::<String>(init, "store"))
      .with_auto_start_journals(journals.iter().map(String::as_str))
      .with_auto_start_snapshot_stores(stores.iter().map(String::as_str));
    let setup =
      SECTIONS.iter().fold(setup, |setup, section| setup.with_plugin(section.path, section.settings(&created)));
    let spec = FraktorSpec::with_setup("PluginLookup", ActorSystemSetup::empty().with_setup(setup));
    let stream = spec.system().event_stream();
    assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<Warning>()));
    assert!(stream.subscribe(Some(spec.test_actor()), EventClass::of::<StepOver>()));
    // Nothing has asked for the extension, so nothing may be created yet.
    let shown = Shown { plugins: created.lock().expect("the plugins").clone(), ..Shown::default() };
    Self { spec, created, actors: Vec::new(), shown }
  }

  fn look_up(&mut self, kind: &str, id: String) {
    let found =
      Persistence::get(&self.spec.system().downgrade()).map_err(PluginLookupError::from).and_then(|persistence| {
        match kind {
          | "extension" => Ok((-1, 0)),
          | "adapters" => persistence.adapters_for(&id).map(|adapters| (-1, number_of(&adapters))),
          | "journal" => persistence.journal_for(&id).map(|journal| (self.place_of(journal), 0)),
          | _ => persistence.snapshot_store_for(&id).map(|store| (self.place_of(store), 0)),
        }
      });
    let (how, (plugin, adapters)) = found.map_or(("failed", (-1, 0)), |found| ("done", found));
    self.shown.lookups.push(Lookup { kind: kind.into(), id, how: how.into(), plugin, adapters });
  }

  /// The place of the plugin with this actor. A plugin keeps its actor.
  fn place_of(&mut self, actor: ActorRef) -> i64 {
    let name = actor.path().name().to_owned();
    let place = self.created.lock().expect("the plugins").iter().position(|plugin| plugin.path == name);
    let place = place.unwrap_or_else(|| panic!("no plugin was created for {name}"));
    match self.actors.iter().find(|(known, _)| *known == place) {
      | Some((_, known)) => assert_eq!(*known, actor, "the actor of {name}"),
      | None => self.actors.push((place, actor)),
    }
    i64::try_from(place).expect("a place in a short list")
  }

  /// Collects what the step has shown besides the end of its lookup.
  fn collect(&mut self) {
    // An extension that fails may have created some plugins of its lists before, which no lookup
    // finds. The contract leaves them open, and its walks have none.
    if let Ok(persistence) = Persistence::get(&self.spec.system().downgrade()) {
      self.collect_plugins(&persistence);
    }
    self.collect_warnings();
  }

  fn collect_plugins(&mut self, persistence: &Persistence) {
    self.shown.plugins.clone_from(&self.created.lock().expect("the plugins"));
    for plugin in self.shown.plugins.iter_mut().filter(|plugin| plugin.kind == "journal") {
      plugin.adapters = number_of(&persistence.adapters_for(&plugin.path).expect("the adapters of the plugin"));
    }
  }

  fn collect_warnings(&mut self) {
    self.spec.system().event_stream().publish(StepOver);
    loop {
      let arrived = self.spec.test_kit_mut().receive_n(1, Duration::from_secs(5)).remove(0);
      if arrived.downcast_ref::<StepOver>().is_some() {
        return;
      }
      let warning = arrived.downcast_ref::<Warning>().expect("a warning");
      let missing = |message: &str| message.starts_with("No default snapshot store configured!");
      self.shown.warnings += usize::from(warning.message().is_some_and(missing));
    }
  }
}

/// The kind of lookup that `action` of the contract makes.
fn kind_of(action: &str) -> &'static str {
  match action {
    | "usesTheExtension" => "extension",
    | "asksForAdapters" | "adaptersBugCreatesThePlugin" => "adapters",
    | "asksForAStore" | "lookupBugNeedsADefaultStore" | "lookupBugKeepsSilent" | "lookupBugWarnsEachTime" => "store",
    | extension if extension.starts_with("extensionBug") => "extension",
    | journal if journal == "asksForAJournal" || journal.starts_with("lookupBug") => "journal",
    | other => panic!("unknown action {other}"),
  }
}

#[derive(Default)]
struct PluginLookup(Option<Walk>);

impl ReplayDriver for PluginLookup {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["s"], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "init" {
      self.0 = Some(Walk::start(step));
      return Ok(());
    }
    let walk = self.0.as_mut().expect("a walk begins with init");
    let kind = kind_of(step.action_taken());
    let id = if kind == "extension" { String::new() } else { pick(step, "id") };
    walk.look_up(kind, id);
    walk.collect();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("a walk begins with init").shown.clone())
  }
}

impl Driver for PluginLookup {
  type State = Shown;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<PluginLookup> for Shown {
  fn from_driver(driver: &PluginLookup) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn follow(step: &str, count: usize) -> Result<usize, String> {
  let walks = Walks { edits: &[WITHOUT_OWN_CONFIGURATION], step, count, steps: 6 };
  run_mbt(SPEC, &walks, PluginLookup::default())
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn plugins_are_looked_up_as_the_contract_says() {
  let min_states = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Live { 300 } else { 1 };
  let states = follow("settledStep", 300).unwrap_or_else(|difference| panic!("{difference}"));
  assert!(states > min_states, "the walks have no lookup");
}

/// Each broken version of the contract differs from the extension at the broken step,
/// in the part that the version gets wrong.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn plugin_lookups_leave_each_broken_contract_where_it_differs() {
  let versions = [
    ("lookupBugCreatesOneForEach", "lookups"),
    ("lookupBugIgnoresTheId", "lookups"),
    ("lookupBugTakesTheDefault", "lookups"),
    ("lookupBugHidesTheMistake", "lookups"),
    ("lookupBugNeedsADefaultStore", "lookups"),
    ("lookupBugKeepsSilent", "warnings"),
    ("lookupBugWarnsEachTime", "warnings"),
    ("lookupBugNeverEnds", "lookups"),
    ("adaptersBugCreatesThePlugin", "plugins"),
    ("extensionBugForgetsTheLists", "plugins"),
    ("extensionBugStartsAll", "plugins"),
    ("extensionBugNeedsADefault", "lookups"),
    ("extensionBugForgivesTheLists", "lookups"),
  ];
  for (broken, part) in versions {
    let difference = follow(&format!("any {{ settledStep, {broken} }}"), 100).expect_err(broken);
    assert!(difference.contains(&format!(" {broken}.{part}: expected ")), "{broken} differs elsewhere: {difference}");
  }
}
