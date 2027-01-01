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

//! Values of the user that panic as a registry of the serializers lets go of them (#4028). A second panic
//! while the first one unwinds would abort the process. So every case runs in a child process.
//!
//! Pekko finds the methods of these classes by reflection (`ProtobufSerializer.scala:117-164`,
//! `ThrowableSupport.scala:72-104`, `DaemonMsgCreateSerializer.scala:184-222`), and leaves everything else
//! to the garbage collector. So no registry can fail there.

extern crate fraktor_remote_testkit;

use std::collections::BTreeSet;
use std::env;
use std::error::Error;
use std::fmt;
use std::process::Command;
use std::sync::{Arc, Mutex, PoisonError};

use fraktor_actor_kernel::kernel::actor::supervision::{StackTraceElement, Throwable};
use fraktor_remote_kernel::kernel::serialization::protobuf::ProtobufTypeRegistry;
use fraktor_remote_kernel::kernel::serialization::remote_deployment::{ActorFactoryRegistry, RemoteDeploymentError};
use fraktor_remote_kernel::kernel::serialization::throwable::ThrowableTypeRegistry;

const IN_CHILD: &str = "FRAKTOR_TYPE_REGISTRY_DROP_CHILD";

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

/// Registers a message type whose writer and parser own the values `numbers`.
fn message_type(
  registry: ProtobufTypeRegistry,
  name: &str,
  numbers: [usize; 2],
  drops: &Drops,
) -> ProtobufTypeRegistry {
  let [writer, parser] = numbers.map(|number| Held::new(number, drops));
  let write = move |_: &String| {
    Held::stay(&writer);
    Err("not written")
  };
  let parse = move |_: &[u8]| -> Result<String, &str> {
    Held::stay(&parser);
    Err("not parsed")
  };
  registry.with_type(name, &[], write, parse)
}

#[test]
fn a_protobuf_registry_drops_the_functions_of_its_types_one_by_one() {
  in_a_child_process("a_protobuf_registry_drops_the_functions_of_its_types_one_by_one", || {
    let drops = Drops::default();
    let one = message_type(ProtobufTypeRegistry::default(), "One", [1, 2], &drops);
    drop(message_type(one, "Two", [3, 4], &drops));
    assert_eq!(drops.seen(), [1, 2, 3, 4]);
  });
}

#[test]
fn a_later_protobuf_type_takes_the_place_of_an_earlier_one() {
  in_a_child_process("a_later_protobuf_type_takes_the_place_of_an_earlier_one", || {
    let drops = Drops::default();
    let one = message_type(ProtobufTypeRegistry::default(), "One", [1, 2], &drops);
    let registry = message_type(one, "One", [3, 4], &drops);
    assert_eq!(drops.seen(), [1, 2]);
    drop(registry);
    assert_eq!(drops.seen(), [1, 2, 3, 4]);
  });
}

/// Registers a factory that owns the value `number`.
fn register(
  registry: &mut ActorFactoryRegistry,
  class: &str,
  number: usize,
  drops: &Drops,
) -> Result<(), RemoteDeploymentError> {
  let held = Held::new(number, drops);
  registry.register(class, move |_| {
    Held::stay(&held);
    None
  })
}

#[test]
fn an_actor_registry_drops_its_factories_one_by_one() {
  in_a_child_process("an_actor_registry_drops_its_factories_one_by_one", || {
    let drops = Drops::default();
    let mut registry = ActorFactoryRegistry::new();
    register(&mut registry, "One", 1, &drops).expect("the class is new");
    register(&mut registry, "Two", 2, &drops).expect("the class is new");
    drop(registry);
    assert_eq!(drops.seen(), [1, 2]);
  });
}

#[test]
fn an_actor_registry_keeps_the_panic_of_a_factory_that_it_refuses() {
  in_a_child_process("an_actor_registry_keeps_the_panic_of_a_factory_that_it_refuses", || {
    let drops = Drops::default();
    let mut registry = ActorFactoryRegistry::new();
    register(&mut registry, "One", 1, &drops).expect("the class is new");
    let refused = register(&mut registry, "One", 2, &drops);
    assert!(matches!(refused, Err(RemoteDeploymentError::AlreadyRegistered { class_name }) if class_name == "One"));
    assert_eq!(drops.seen(), [2]);
    drop(registry);
    assert_eq!(drops.seen(), [1, 2]);
  });
}

/// A failure whose drop panics.
#[derive(Clone, Debug)]
struct Frail(Arc<Held>);

impl fmt::Display for Frail {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "failure {}", self.0 .0)
  }
}

impl Error for Frail {}

impl Throwable for Frail {
  fn stack_trace(&self) -> &[StackTraceElement] {
    &[]
  }

  fn set_stack_trace(&mut self, _: Vec<StackTraceElement>) {}
}

/// This registry keeps names and `fn` pointers, which own no value. So no drop of the user can run.
#[test]
fn a_throwable_registry_holds_no_value_of_the_user() {
  in_a_child_process("a_throwable_registry_holds_no_value_of_the_user", || {
    fn made(text: String) -> Frail {
      panic!("nobody makes {text}")
    }
    let registry = ThrowableTypeRegistry::default().with_type("One", &[], made).with_type("Two", &[], made);
    drop(registry.clone().with_type("One", &[], made));
    drop(registry);
  });
}
