// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `NullEmptyStateTest.java:32-125` over the in-memory journal. `None` stands for the `null` of the original.

mod event_sourced_behavior {
  mod in_memory_kit;

  pub(crate) use in_memory_kit::in_memory_test_kit;
}

use event_sourced_behavior::in_memory_test_kit;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};

fn text(state: Option<&String>) -> &str {
  state.map_or("null", String::as_str)
}

/// `NullEmptyStateTest.java:44-93`.
fn null_empty_state(persistence_id: &str, probe: &ActorRef<String>) -> Behavior<String> {
  let (recovered, handled) = (probe.clone(), probe.clone());
  EventSourcedBehavior::new(
    persistence_id,
    None,
    |_: &Option<String>, command: &String| -> Effect<String, Option<String>> {
      if command == "stop" {
        Effect::stop().into()
      } else {
        Effect::persist(command.clone()).into()
      }
    },
    move |state: Option<String>, event: &String| {
      handled.tell(format!("eventHandler:{}:{event}", text(state.as_ref())));
      Some(state.map_or_else(|| event.clone(), |state| state + event))
    },
  )
  .receive_signal(move |state, signal, _| {
    let completed = matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted));
    if completed {
      recovered.tell(format!("onRecoveryCompleted:{}", text(state.as_ref())));
    }
    Ok(completed)
  })
  .into_behavior()
}

/// `NullEmptyStateTest.java:95-124`.
#[test]
fn handle_null_state() {
  let kit = in_memory_test_kit("NullEmptyStateTest");
  let probe = kit.create_test_probe();
  let expect = |message: &str| probe.expect_message(message.to_owned());
  let behavior = null_empty_state("a", probe.actor_ref());

  let first = kit.spawn(behavior.clone());
  expect("onRecoveryCompleted:null");
  first.tell("stop".to_owned());
  probe.expect_terminated(&first);

  let second = kit.spawn(behavior.clone());
  expect("onRecoveryCompleted:null");
  second.tell("one".to_owned());
  expect("eventHandler:null:one");
  second.tell("two".to_owned());
  expect("eventHandler:one:two");
  second.tell("stop".to_owned());
  probe.expect_terminated(&second);

  let third = kit.spawn(behavior);
  expect("eventHandler:null:one");
  expect("eventHandler:one:two");
  expect("onRecoveryCompleted:onetwo");
  third.tell("three".to_owned());
  expect("eventHandler:onetwo:three");
}
