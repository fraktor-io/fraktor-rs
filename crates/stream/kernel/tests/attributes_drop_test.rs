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

//! Attributes of the user that panic as an `Attributes` lets go of them (#4028). A second panic while the
//! first one unwinds would abort the process. So every case runs in a child process.
//!
//! Pekko keeps them in an immutable list and a map, and leaves them to the garbage collector
//! (`Attributes.scala:54-56`). So neither the end of the attributes nor a new one can fail there.

use std::any::Any;
use std::collections::BTreeSet;
use std::env;
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

// Links the execution host.
use fraktor_actor as _;
use fraktor_stream_kernel::kernel::attributes::{Attribute, Attributes};

const IN_CHILD: &str = "FRAKTOR_ATTRIBUTES_DROP_CHILD";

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
}

impl Drop for Held {
  fn drop(&mut self) {
    let is_first = self.1 .0.lock().unwrap_or_else(PoisonError::into_inner).insert(self.0);
    assert!(is_first, "value {} goes only once", self.0);
    panic!("the drop of value {} panics (expected)", self.0);
  }
}

/// An attribute with a value of the user. Each `KIND` is a type of its own, of which the attributes
/// name one as mandatory if they are `MANDATORY`.
#[derive(Debug)]
struct Kept<const KIND: usize, const MANDATORY: bool> {
  _held: Held,
}

impl<const KIND: usize, const MANDATORY: bool> Kept<KIND, MANDATORY> {
  fn new(number: usize, drops: &Drops) -> Self {
    Self { _held: Held::new(number, drops) }
  }
}

impl<const KIND: usize, const MANDATORY: bool> Attribute for Kept<KIND, MANDATORY> {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn is_mandatory(&self) -> bool {
    MANDATORY
  }
}

#[test]
fn attributes_drop_every_attribute_of_the_list() {
  in_a_child_process("attributes_drop_every_attribute_of_the_list", || {
    let drops = Drops::default();
    let attributes = Attributes::none()
      .and_attribute(Kept::<1, false>::new(1, &drops))
      .and_attribute(Kept::<2, false>::new(2, &drops));
    assert!(drops.seen().is_empty(), "the attributes hold both");
    drop(attributes);
    assert_eq!(drops.seen(), [1, 2]);
  });
}

#[test]
fn attributes_drop_every_mandatory_attribute() {
  in_a_child_process("attributes_drop_every_mandatory_attribute", || {
    let drops = Drops::default();
    let attributes = Attributes::from_attribute(Kept::<1, true>::new(1, &drops));
    let more = attributes.and(&Attributes::from_attribute(Kept::<2, true>::new(2, &drops)));
    drop(attributes);
    assert!(drops.seen().is_empty(), "the combined attributes hold both");
    drop(more);
    assert_eq!(drops.seen(), [1, 2]);
  });
}

/// A later mandatory attribute of the same type takes the place of the earlier one in the map. The list
/// still has both, so nothing goes before its end.
#[test]
fn a_later_mandatory_attribute_drops_no_earlier_one() {
  in_a_child_process("a_later_mandatory_attribute_drops_no_earlier_one", || {
    let drops = Drops::default();
    let attributes = Attributes::from_attribute(Kept::<1, true>::new(1, &drops));
    let more = attributes.and_attribute(Kept::<1, true>::new(2, &drops));
    drop(attributes);
    assert!(drops.seen().is_empty(), "the list holds both");
    drop(more);
    assert_eq!(drops.seen(), [1, 2]);
  });
}
