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

//! Port of Pekko v2.0.0 `DurableStateBehaviorInterceptorSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
};
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_persistence_typed_kernel::durable_state::{DurableStateBehavior, Effect};

use crate::{
  effector::run_until_idle,
  state_sourced_effector::{Fixture, Log},
};

/// `DurableStateBehaviorInterceptorSpec.testBehavior`.
fn test_behavior(log: &Log, id: &'static str) -> Behavior<String> {
  let log = log.clone();
  Behaviors::setup(move |_| {
    let (log, store) = (log.clone(), Arc::new(InMemoryDurableStateStore::new()));
    DurableStateBehavior::new(id, String::new(), store, move |_: &String, command: &String| {
      let log = log.clone();
      Effect::persist(command.clone()).then_run(move |state: &String| log.note(state.clone()))
    })
    .into_behavior()
  })
}

fn assert_notes(fixture: &Fixture, behavior: Behavior<String>, notes: &[&str]) {
  let actor = fixture.kit.spawn(behavior);
  actor.tell("a".to_owned());
  actor.tell("bc".to_owned());
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), notes);
}

struct ToUpper;

impl BehaviorInterceptor<String> for ToUpper {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<String>,
    message: String,
    target: &ReceiveTarget<'_, String>,
  ) -> Result<PartialReceive<String>, ActorError> {
    target.apply(ctx, message.to_uppercase())
  }
}

#[test]
fn be_possible_to_combine_with_another_interceptor() {
  let fixture = Fixture::new();
  let behavior = Behaviors::intercept(|| ToUpper, test_behavior(&fixture.log, "c1"));
  assert_notes(&fixture, behavior, &["A", "BC"]);
}

#[test]
fn be_possible_to_combine_with_transform_messages() {
  let fixture = Fixture::new();
  let behavior = test_behavior(&fixture.log, "c2").transform_messages(|text: String| Some(text.to_uppercase()));
  assert_notes(&fixture, behavior, &["A", "BC"]);
}

#[test]
fn be_possible_to_combine_with_mdc() {
  let fixture = Fixture::new();
  let (log, seen) = (fixture.log.clone(), Arc::new(Mutex::new(Vec::new())));
  let messages = seen.clone();
  let behavior = Behaviors::setup(move |_| {
    let messages = messages.clone();
    let mdc_for_message = move |message: &String| {
      messages.lock().expect("messages").push(message.clone());
      BTreeMap::from([("msg".to_owned(), message.to_uppercase())])
    };
    let static_mdc = BTreeMap::from([("pid".to_owned(), "c3".to_owned())]);
    Behaviors::with_mdc(static_mdc, mdc_for_message, test_behavior(&log, "c3"))
  });
  assert_notes(&fixture, behavior, &["a", "bc"]);
  assert_eq!(*seen.lock().expect("messages"), ["a", "bc"]);
}
