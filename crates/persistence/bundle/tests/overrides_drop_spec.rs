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

//! The drops of explicit overrides of the persistence settings, if each value of the user in them
//! panics (#3974).
//!
//! A second panic while the first one unwinds aborts the process. So every case runs in a child
//! process of this binary. Pekko leaves the configuration of the plugins to the garbage collector
//! (`Persistence.scala:405-419`).

use std::{
  env,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_config_kernel::Config;
use fraktor_persistence::config::{PersistenceSetupConfigExt, PersistenceSetupOverrides};
use fraktor_persistence_kernel::{
  classic::InternalStashOverflowStrategy,
  extension::{DurableStateStoreSettings, PersistenceSetup, PluginSettings},
  journal::inmem::{InmemJournal, InmemJournalSettings},
};
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;

const IN_CHILD: &str = "FRAKTOR_OVERRIDES_DROP_CHILD";

/// A value of the user, whose drop panics after it has been counted.
struct Held(Arc<AtomicUsize>);

impl Drop for Held {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
    panic!("the drop of a value panics (expected)");
  }
}

fn store(dropped: &Arc<AtomicUsize>) -> DurableStateStoreSettings {
  let held = Held(dropped.clone());
  DurableStateStoreSettings::new(move |_, _| {
    let _: &Held = &held;
    Ok(InMemoryDurableStateStore::new())
  })
}

fn journal(dropped: &Arc<AtomicUsize>) -> PluginSettings {
  let held = Held(dropped.clone());
  PluginSettings::new(move |_, _| {
    let _: &Held = &held;
    Ok(InmemJournal::props(InmemJournalSettings::new()))
  })
}

fn reply(dropped: &Arc<AtomicUsize>) -> InternalStashOverflowStrategy {
  InternalStashOverflowStrategy::ReplyTo(Message::new(Held(dropped.clone())))
}

/// Overrides with five values of the user.
fn overrides(dropped: &Arc<AtomicUsize>) -> PersistenceSetupOverrides {
  PersistenceSetupOverrides::new()
    .with_default_internal_stash_overflow_strategy(reply(dropped))
    .with_plugin("first.journal", journal(dropped))
    .with_plugin("second.journal", journal(dropped))
    .with_durable_state_store("first.state", store(dropped))
    .with_durable_state_store("second.state", store(dropped))
}

/// Runs `body` in a child process, with the number of the values that have been dropped.
fn alone(name: &str, body: impl FnOnce(&Arc<AtomicUsize>)) {
  if env::var_os(IN_CHILD).is_some() {
    return body(&Arc::default());
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

#[test]
fn stores_of_overrides() {
  alone("stores_of_overrides", |dropped| {
    let overrides = PersistenceSetupOverrides::new()
      .with_durable_state_store("first.state", store(dropped))
      .with_durable_state_store("second.state", store(dropped));
    drop(overrides);
    assert_eq!(dropped.load(Ordering::Relaxed), 2);
  });
}

#[test]
fn a_store_and_a_response_of_overrides() {
  alone("a_store_and_a_response_of_overrides", |dropped| {
    let overrides = PersistenceSetupOverrides::new()
      .with_default_internal_stash_overflow_strategy(reply(dropped))
      .with_durable_state_store("first.state", store(dropped));
    drop(overrides);
    assert_eq!(dropped.load(Ordering::Relaxed), 2);
  });
}

/// The builder drops what a later call replaces.
#[test]
fn overrides_that_others_replace() {
  alone("overrides_that_others_replace", |dropped| {
    let others = Arc::default();
    let overrides = overrides(dropped)
      .with_default_internal_stash_overflow_strategy(InternalStashOverflowStrategy::DiscardToDeadLetter)
      .with_plugin("first.journal", journal(&others))
      .with_plugin("second.journal", journal(&others))
      .with_durable_state_store("first.state", store(&others))
      .with_durable_state_store("second.state", store(&others));
    assert_eq!(dropped.load(Ordering::Relaxed), 5);
    drop(overrides);
    assert_eq!(others.load(Ordering::Relaxed), 4);
  });
}

/// The setup shares the values with the overrides that it is made from.
#[test]
fn a_setup_made_from_overrides() {
  alone("a_setup_made_from_overrides", |dropped| {
    let overrides = overrides(dropped);
    let config = Config::parse_str("").expect("an empty configuration");
    let setup = PersistenceSetup::from_config_with_overrides(&config, &overrides).expect("the setup");
    drop(overrides);
    assert_eq!(dropped.load(Ordering::Relaxed), 0, "the setup has them");
    drop(setup);
    assert_eq!(dropped.load(Ordering::Relaxed), 5);
  });
}
