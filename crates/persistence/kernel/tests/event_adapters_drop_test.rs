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

//! Event adapters that panic as a journal lets go of them (#4092). A second panic while the first one
//! unwinds would abort the process. So every case runs in a child process.
//!
//! Pekko keeps the adapters in a map and in the bindings (`EventAdapters.scala:32-36`), and leaves
//! them to the garbage collector. So no journal can fail there.

use std::collections::BTreeSet;
use std::env;
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, extension::ExtensionError, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
  serialization::setup::SerializationSetup,
};
use fraktor_persistence_kernel::adapter::{EventAdapter, EventAdapterSettings, EventAdapters, ReadEventAdapter};

const IN_CHILD: &str = "FRAKTOR_EVENT_ADAPTERS_DROP_CHILD";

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

/// The numbers of the adapters that have been dropped.
#[derive(Clone, Default)]
struct Drops(Arc<Mutex<BTreeSet<usize>>>);

impl Drops {
  fn seen(&self) -> Vec<usize> {
    self.0.lock().unwrap_or_else(PoisonError::into_inner).iter().copied().collect()
  }
}

/// An adapter of the user. Its drop notes its number and panics.
struct Held(usize, Drops);

impl ReadEventAdapter for Held {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok(vec![event.clone()])
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    let is_first = self.1 .0.lock().unwrap_or_else(PoisonError::into_inner).insert(self.0);
    assert!(is_first, "adapter {} goes only once", self.0);
    panic!("the drop of adapter {} panics (expected)", self.0);
  }
}

fn two_adapters(drops: &Drops) -> EventAdapterSettings {
  let (one, two) = (drops.clone(), drops.clone());
  EventAdapterSettings::new()
    .with_adapter("one", move |_| Ok(EventAdapter::read_only(Held(1, one.clone()))))
    .with_adapter("two", move |_| Ok(EventAdapter::read_only(Held(2, two.clone()))))
}

fn system() -> ActorSystem {
  let setup = SerializationSetup::new(|cx| {
    cx.types().register::<i64>("java.lang.Long");
    cx.types().register::<i32>("java.lang.Integer");
    Vec::new()
  });
  let boundary = Arc::new(ChannelBoundary::new());
  ActorSystem::with_setup("EventAdaptersDrop", boundary, ActorSystemSetup::empty().with_setup(setup))
}

#[test]
fn the_adapters_of_two_event_types() {
  in_a_child_process("the_adapters_of_two_event_types", || {
    let (system, drops) = (system(), Drops::default());
    let settings =
      two_adapters(&drops).with_binding("java.lang.Long", ["one"]).with_binding("java.lang.Integer", ["two"]);
    let adapters = EventAdapters::new(&system.downgrade(), &settings).expect("every binding names an adapter");
    assert_eq!(drops.seen(), [], "the bindings keep the adapters");
    drop(adapters);
    assert_eq!(drops.seen(), [1, 2]);
  });
}

#[test]
fn two_adapters_of_one_event_type() {
  in_a_child_process("two_adapters_of_one_event_type", || {
    let (system, drops) = (system(), Drops::default());
    let settings = two_adapters(&drops).with_binding("java.lang.Long", ["one", "two"]);
    let adapters = EventAdapters::new(&system.downgrade(), &settings).expect("every binding names an adapter");
    let adapter = adapters.for_event(&Message::new(1_i64));
    drop(adapters);
    assert_eq!(drops.seen(), [], "the clone keeps the adapters");
    drop(adapter);
    assert_eq!(drops.seen(), [1, 2]);
  });
}

#[test]
fn adapters_before_one_that_cannot_be_created() {
  in_a_child_process("adapters_before_one_that_cannot_be_created", || {
    let (system, drops) = (system(), Drops::default());
    let settings = two_adapters(&drops).with_adapter("unable", |_| Err(ExtensionError::new("NoAdapter", "no adapter")));
    assert!(EventAdapters::new(&system.downgrade(), &settings).is_err());
    assert_eq!(drops.seen(), [1, 2]);
  });
}
