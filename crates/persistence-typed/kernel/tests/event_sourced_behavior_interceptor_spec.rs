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

//! `EventSourcedBehaviorInterceptorSpec.scala:33-124` over the journal of the persistence test kit.

use std::collections::BTreeMap;

use fraktor_actor_kernel::kernel::actor::{setup::ActorSystemSetup, supervision::ActorError};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
};
use fraktor_persistence_testkit::kit::PersistenceTestKitPlugin;
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const PERSISTENCE_ID: &str = "c1";

fn test_kit() -> ActorTestKit {
  let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup());
  ActorTestKit::with_setup("EventSourcedBehaviorInterceptorSpec", setup)
}

fn test_behavior(probe: ActorRef<String>) -> Behavior<String> {
  Behaviors::setup(move |_| {
    let probe = probe.clone();
    EventSourcedBehavior::new(
      PERSISTENCE_ID,
      String::new(),
      move |_: &String, command: &String| {
        let probe = probe.clone();
        Effect::persist(command.clone()).then_run(move |new_state: &String| probe.tell(new_state.clone()))
      },
      |state: String, event: &String| state + event,
    )
    .into_behavior()
  })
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

/// Sends "a" and "bc" to the behavior that `wrap` makes, and expects the two states.
fn expect_states(wrap: impl FnOnce(Behavior<String>) -> Behavior<String>, expected: [&str; 2]) {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(wrap(test_behavior(probe.actor_ref().clone())));
  actor.tell("a".to_owned());
  actor.tell("bc".to_owned());
  for state in expected {
    probe.expect_message(state.to_owned());
  }
}

/// `EventSourcedBehaviorInterceptorSpec.scala:70-90`.
#[test]
fn be_possible_to_combine_with_another_interceptor() {
  expect_states(|behavior| Behaviors::intercept(|| ToUpper, behavior), ["A", "ABC"]);
}

/// `EventSourcedBehaviorInterceptorSpec.scala:92-103`.
#[test]
fn be_possible_to_combine_with_transform_messages() {
  expect_states(|behavior| behavior.transform_messages(|message: String| Some(message.to_uppercase())), ["A", "ABC"]);
}

/// `EventSourcedBehaviorInterceptorSpec.scala:105-121`.
#[test]
fn be_possible_to_combine_with_mdc() {
  let with_mdc = |behavior: Behavior<String>| {
    Behaviors::setup(move |_| {
      let static_mdc = BTreeMap::from([("pid".to_owned(), PERSISTENCE_ID.to_owned())]);
      let mdc_for_message = |message: &String| BTreeMap::from([("msg".to_owned(), message.to_uppercase())]);
      Behaviors::with_mdc(static_mdc, mdc_for_message, behavior.clone())
    })
  };
  expect_states(with_mdc, ["a", "abc"]);
}
