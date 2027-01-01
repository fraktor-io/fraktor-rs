// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Implementations of a lease that panic as their setup lets go of them (#4028). A second panic while
//! the first one unwinds would abort the process. So every case runs in a child process.
//!
//! Pekko loads the class of a lease by its name (`LeaseProvider.scala:104-117`), and leaves everything
//! else to the garbage collector. So no setup can fail there.

use std::collections::BTreeSet;
use std::env;
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

use fraktor_coordination::lease::{config::CoordinationSetup, LeaseError};

const IN_CHILD: &str = "FRAKTOR_COORDINATION_SETUP_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("setup_drop_test::{name}"), "--nocapture"])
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

/// Registers under `name` an implementation that owns the value `number`.
fn implementation(setup: CoordinationSetup, name: &str, number: usize, drops: &Drops) -> CoordinationSetup {
  let held = Held::new(number, drops);
  setup.with_implementation(name, move |_, _| {
    Held::stay(&held);
    Err(LeaseError::Failed(String::from("no lease")))
  })
}

fn two_implementations(drops: &Drops) -> CoordinationSetup {
  implementation(implementation(CoordinationSetup::new(), "one", 1, drops), "two", 2, drops)
}

#[test]
fn a_setup_drops_its_implementations_one_by_one() {
  in_a_child_process("a_setup_drops_its_implementations_one_by_one", || {
    let drops = Drops::default();
    let setup = two_implementations(&drops);
    let copy = setup.clone();
    drop(setup);
    assert!(drops.seen().is_empty(), "the copy holds both");
    drop(copy);
    assert_eq!(drops.seen(), [1, 2]);
  });
}

#[test]
fn a_later_implementation_takes_the_place_of_an_earlier_one() {
  in_a_child_process("a_later_implementation_takes_the_place_of_an_earlier_one", || {
    let drops = Drops::default();
    let setup = implementation(two_implementations(&drops), "one", 3, &drops);
    assert_eq!(drops.seen(), [1]);
    drop(setup);
    assert_eq!(drops.seen(), [1, 2, 3]);
  });
}
