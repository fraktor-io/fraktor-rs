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

//! Factories of durable state stores that panic as a `PersistenceSetup` lets go of them (#4028). A second
//! panic while the first one unwinds would abort the process. So every case runs in a child process.
//!
//! Pekko loads the class of a provider by its name (`PersistencePlugin.scala:79-114`), and leaves
//! everything else to the garbage collector. So no setup can fail there.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::env;
use std::future::Ready;
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

// Links the execution host.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::extension::ExtensionError;
use fraktor_persistence_kernel::extension::{DurableStateStoreSettings, PersistenceSetup};
use fraktor_persistence_port::durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort};

const IN_CHILD: &str = "FRAKTOR_PERSISTENCE_SETUP_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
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

/// The numbers of the values that have been dropped.
#[derive(Clone, Debug, Default)]
struct Drops(Arc<Mutex<BTreeSet<usize>>>);

impl Drops {
  fn seen(&self) -> Vec<usize> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).iter().copied().collect()
  }
}

/// A value of the user. Its drop notes its number and panics.
#[derive(Debug)]
struct Held(usize, Drops);

impl Held {
  fn new(number: usize, drops: &Drops) -> Self {
    Self(number, drops.clone())
  }

  /// Makes the closure around it own the whole value.
  fn stay(_held: &Self) {}
}

impl Drop for Held {
  fn drop(&mut self) {
    let is_first = self.1 .0.lock().unwrap_or_else(PoisonError::into_inner).insert(self.0);
    assert!(is_first, "value {} goes only once", self.0);
    panic!("the drop of value {} panics (expected)", self.0);
  }
}

/// A store that nobody makes.
struct NoStore(Infallible);

impl DurableStateStorePort for NoStore {
  type DeleteFuture<'a> = Ready<Result<(), DurableStateError>>;
  type GetFuture<'a> = Ready<Result<(Option<DurableStateRecord>, u64), DurableStateError>>;
  type UpsertFuture<'a> = Ready<Result<(), DurableStateError>>;

  fn get_object<'a>(&'a self, _: &'a str) -> Self::GetFuture<'a> {
    match self.0 {}
  }

  fn upsert_object(&self, _: DurableStateRecord) -> Self::UpsertFuture<'_> {
    match self.0 {}
  }

  fn delete_object<'a>(&'a self, _: &'a str, _: Option<u64>) -> Self::DeleteFuture<'a> {
    match self.0 {}
  }
}

/// Adds the store `name`, whose factory owns the value `number`.
fn store(setup: PersistenceSetup, name: &str, number: usize, drops: &Drops) -> PersistenceSetup {
  let held = Held::new(number, drops);
  let create = move |_: &_, _: &str| -> Result<NoStore, ExtensionError> {
    Held::stay(&held);
    Err(ExtensionError::new("NoStore", "no store"))
  };
  setup.with_durable_state_store(name, DurableStateStoreSettings::new(create))
}

fn two_stores(drops: &Drops) -> PersistenceSetup {
  store(store(PersistenceSetup::new(), "one", 1, drops), "two", 2, drops)
}

#[test]
fn a_setup_drops_its_stores_one_by_one() {
  in_a_child_process("a_setup_drops_its_stores_one_by_one", || {
    let drops = Drops::default();
    drop(two_stores(&drops));
    assert_eq!(drops.seen(), [1, 2]);
  });
}

#[test]
fn a_later_store_takes_the_place_of_an_earlier_one() {
  in_a_child_process("a_later_store_takes_the_place_of_an_earlier_one", || {
    let drops = Drops::default();
    let setup = store(two_stores(&drops), "one", 3, &drops);
    assert_eq!(drops.seen(), [1]);
    drop(setup);
    assert_eq!(drops.seen(), [1, 2, 3]);
  });
}
