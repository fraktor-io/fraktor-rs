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

//! The end of every owner of plugin settings, event adapters and stores, if the drop of each value of
//! the user in them panics (#3974).
//!
//! A second panic while the first one unwinds would abort the process. So every case runs in a child
//! process of this binary, whose end is part of the check. Pekko makes the plugins and leaves them to
//! the garbage collector (`Persistence.scala:405-451`, `EventAdapters.scala:63-108`,
//! `DurableStateStoreRegistry.scala:57-133`).

use fraktor_actor_kernel::kernel::{actor::extension::ExtensionError, message::Message};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapters},
  extension::{PersistenceSetup, RuntimePluginConfig},
};

use super::{
  child_process::in_a_child_process,
  notes::Notes,
  part::Part,
  stage::{adapters, journal, plugins, reply, snapshots, store, Adapter, Stage, EVERY_EVENT, STORES},
};

/// Runs `body` in a child process.
fn alone(name: &str, body: impl FnOnce(Stage)) {
  in_a_child_process(module_path!(), name, || body(Stage::new()));
}

/// `parts` have lost each of their values once, and nobody has lost another one.
fn assert_dropped(notes: &Notes, parts: &[Part]) {
  for part in Part::ALL {
    let expected = if parts.contains(&part) { part.count() } else { 0 };
    assert_eq!(notes.dropped(part), expected, "{part:?}");
  }
}

/// Drops `owner`, which holds the last two values of `part`.
fn drop_the_last(notes: &Notes, owner: impl Sized, part: Part) {
  assert_eq!(notes.dropped(part), 0, "the owner has them");
  notes.arm(&[part]);
  drop(owner);
  assert_eq!(notes.dropped(part), 2, "each value goes once");
}

#[test]
fn the_stores_of_a_setup() {
  alone("the_stores_of_a_setup", |_| {
    let notes = Notes::default();
    let setup = STORES
      .into_iter()
      .fold(PersistenceSetup::new(), |setup, path| setup.with_durable_state_store(path, store(&notes)));
    drop_the_last(&notes, setup, Part::StoreFactories);
  });
}

#[test]
fn the_plugins_of_a_setup() {
  alone("the_plugins_of_a_setup", |_| {
    let notes = Notes::default();
    let setup = PersistenceSetup::new().with_plugin("journal", journal(&notes)).with_plugin("store", snapshots(&notes));
    drop_the_last(&notes, setup, Part::PluginFactories);
  });
}

/// The response of the default overflow strategy is a value of the user, too.
#[test]
fn a_store_and_a_response_of_a_setup() {
  alone("a_store_and_a_response_of_a_setup", |_| {
    let notes = Notes::default();
    let setup = PersistenceSetup::new()
      .with_default_internal_stash_overflow_strategy(reply(&notes))
      .with_durable_state_store(STORES[0], store(&notes));
    notes.arm(&Part::ALL);
    drop(setup);
    assert_eq!((notes.dropped(Part::Response), notes.dropped(Part::StoreFactories)), (1, 1));
  });
}

#[test]
fn the_plugins_of_a_runtime_configuration() {
  alone("the_plugins_of_a_runtime_configuration", |_| {
    let notes = Notes::default();
    let config = RuntimePluginConfig::empty()
      .with_journal_plugin_config(journal(&notes))
      .with_snapshot_plugin_config(snapshots(&notes));
    drop_the_last(&notes, config, Part::PluginFactories);
  });
}

/// The registry outlives its system, which had the other handles of the settings.
#[test]
fn the_settings_of_a_registry() {
  alone("the_settings_of_a_registry", |mut stage| {
    stage.start();
    let registry = stage.registry();
    stage.release();
    stage.end();
    let notes = stage.notes.clone();
    drop_the_last(&notes, registry, Part::StoreFactories);
  });
}

#[test]
fn the_stores_of_a_system() {
  alone("the_stores_of_a_system", |mut stage| {
    stage.start();
    stage.look_up_stores();
    assert_dropped(&stage.notes, &[]);
    stage.notes.arm(&[Part::Stores]);
    stage.end();
    assert_dropped(&stage.notes, &[Part::Stores]);
    assert!(stage.others_run());
  });
}

#[test]
fn the_adapters_of_one_event_type() {
  alone("the_adapters_of_one_event_type", |mut stage| {
    stage.start();
    let notes = Notes::default();
    let adapters = EventAdapters::new(&stage.system().downgrade(), &adapters(&notes)).expect("the adapters");
    let adapter = adapters.for_event(&Message::new("event"));
    drop(adapters);
    drop_the_last(&notes, adapter, Part::Adapters);
  });
}

/// Both halves of one adapter are one value of the user.
#[test]
fn the_adapter_of_both_directions() {
  alone("the_adapter_of_both_directions", |mut stage| {
    stage.start();
    let notes = Notes::default();
    let first = notes.value(Part::AdapterFactories);
    let adapter = EventAdapter::new(Adapter(first.make(Part::Adapters)));
    notes.arm(&[Part::Adapters]);
    drop(adapter);
    assert_eq!(notes.dropped(Part::Adapters), 1);
  });
}

#[test]
fn the_adapters_of_two_event_types() {
  alone("the_adapters_of_two_event_types", |mut stage| {
    stage.start();
    let notes = Notes::default();
    let settings = adapters(&notes).with_binding("java.lang.String", ["first"]);
    let adapters = EventAdapters::new(&stage.system().downgrade(), &settings).expect("the adapters");
    drop_the_last(&notes, adapters, Part::Adapters);
  });
}

/// Those made before another factory fails go at once.
#[test]
fn the_adapters_before_a_factory_that_fails() {
  alone("the_adapters_before_a_factory_that_fails", |mut stage| {
    stage.start();
    let notes = Notes::default();
    let settings = adapters(&notes)
      .with_adapter("third", |_| Err(ExtensionError::new("NoAdapter", "the factory fails")))
      .with_binding(EVERY_EVENT, ["third"]);
    notes.arm(&[Part::Adapters]);
    assert!(EventAdapters::new(&stage.system().downgrade(), &settings).is_err());
    assert_eq!(notes.dropped(Part::Adapters), 2);
  });
}

/// The holder of a journal has its adapters and its settings.
#[test]
fn a_started_plugin() {
  alone("a_started_plugin", |mut stage| {
    stage.start();
    stage.start_plugins();
    assert_dropped(&stage.notes, &[]);
    stage.notes.arm(&[Part::Adapters]);
    stage.end();
    assert_dropped(&stage.notes, &[Part::Adapters]);
    assert_eq!(stage.notes.errors(), 0, "nobody hears of the panics");
    assert!(stage.others_run());
  });
}

#[test]
fn everything_at_the_end_of_a_system() {
  alone("everything_at_the_end_of_a_system", |mut stage| {
    stage.start();
    stage.look_up_stores();
    stage.look_up_adapters();
    stage.start_plugins();
    stage.release();
    assert_dropped(&stage.notes, &[]);
    stage.notes.arm(&Part::ALL);
    stage.end();
    assert_dropped(&stage.notes, &Part::ALL[..6]);
    assert_eq!(stage.notes.errors(), 0, "nobody hears of the panics");
    assert!(stage.others_run());
  });
}

/// The actor holds the response next to the behavior.
#[test]
fn a_persistent_actor_and_its_response() {
  alone("a_persistent_actor_and_its_response", |mut stage| {
    stage.start();
    stage.notes.arm(&[Part::Member]);
    stage.run_actor();
    assert_dropped(&stage.notes, &[Part::Member]);
    assert_eq!(stage.notes.errors(), 1, "the kernel publishes the panic of the behavior");
    assert!(stage.others_run());
  });
}

/// Nobody starts a system.
#[test]
fn an_unused_setup() {
  alone("an_unused_setup", |mut stage| {
    let parts = [Part::PluginFactories, Part::AdapterFactories, Part::Response, Part::StoreFactories];
    stage.notes.arm(&parts);
    stage.release();
    assert_dropped(&stage.notes, &parts);
  });
}

/// The builder drops what a later call replaces.
#[test]
fn a_store_that_another_one_replaces() {
  alone("a_store_that_another_one_replaces", |stage| {
    let setup = plugins(&stage.notes);
    stage.notes.arm(&[Part::StoreFactories]);
    let other = Notes::default();
    let setup = STORES.into_iter().fold(setup, |setup, path| setup.with_durable_state_store(path, store(&other)));
    assert_dropped(&stage.notes, &[Part::StoreFactories]);
    drop(setup);
    assert_eq!(other.dropped(Part::StoreFactories), 2);
  });
}
