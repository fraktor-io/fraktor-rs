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

//! `PrimitiveStateTest.java:32-109` over the in-memory journal.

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

/// `PrimitiveStateTest.java:44-84`.
fn primitive_state(persistence_id: &str, probe: &ActorRef<String>) -> Behavior<i32> {
  let (recovered, handled) = (probe.clone(), probe.clone());
  EventSourcedBehavior::new(
    persistence_id,
    0,
    |_: &i32, command: &i32| -> Effect<i32, i32> {
      if *command < 0 {
        Effect::stop().into()
      } else {
        Effect::persist(*command).into()
      }
    },
    move |state: i32, event: &i32| {
      handled.tell(format!("eventHandler:{state}:{event}"));
      state + event
    },
  )
  .receive_signal(move |state, signal, _| {
    let completed = matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted));
    if completed {
      recovered.tell(format!("onRecoveryCompleted:{state}"));
    }
    Ok(completed)
  })
  .into_behavior()
}

/// `PrimitiveStateTest.java:86-108`.
#[test]
fn handle_integer_state() {
  let kit = in_memory_test_kit("PrimitiveStateTest");
  let probe = kit.create_test_probe();
  let expect = |message: &str| probe.expect_message(message.to_owned());
  let behavior = primitive_state("a", probe.actor_ref());

  let first = kit.spawn(behavior.clone());
  expect("onRecoveryCompleted:0");
  first.tell(1);
  expect("eventHandler:0:1");
  first.tell(2);
  expect("eventHandler:1:2");
  first.tell(-1);
  probe.expect_terminated(&first);

  let second = kit.spawn(behavior);
  expect("eventHandler:0:1");
  expect("eventHandler:1:2");
  expect("onRecoveryCompleted:3");
  second.tell(3);
  expect("eventHandler:3:3");
}
