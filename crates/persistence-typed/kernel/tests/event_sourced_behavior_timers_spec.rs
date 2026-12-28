// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `EventSourcedBehaviorTimersSpec.scala:30-127` over the journal of the persistence test kit.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_persistence_testkit::kit::PersistenceTestKitPlugin;
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const PERSISTENCE_ID: &str = "c1";
const SCHEDULED: &str = "scheduled";

fn test_kit() -> ActorTestKit {
  let setup = ActorSystemSetup::empty().with_setup(PersistenceTestKitPlugin::persistence_setup());
  ActorTestKit::with_setup("EventSourcedBehaviorTimersSpec", setup)
}

const APPEND: fn(String, &String) -> String = |state, event| state + event;

fn persist_and_report(command: &str, probe: &ActorRef<String>) -> Effect<String, String> {
  let (command, probe) = (command.to_owned(), probe.clone());
  Effect::persist(command.clone()).then_run(move |_| probe.tell(command)).into()
}

fn test_behavior(probe: ActorRef<String>) -> Behavior<String> {
  Behaviors::setup(move |_| {
    let probe = probe.clone();
    Behaviors::with_timers(move |timers| {
      let probe = probe.clone();
      let on_command = move |_: &String, command: &String| -> Effect<String, String> {
        match command.as_str() {
          | SCHEDULED => {
            probe.tell(SCHEDULED.to_owned());
            Effect::none().into()
          },
          | "cmd-0" => {
            timers.start_single_timer("key", SCHEDULED.to_owned(), Duration::ZERO).expect("timer start must succeed");
            Effect::none().into()
          },
          | command => {
            timers.start_single_timer("key", SCHEDULED.to_owned(), Duration::ZERO).expect("timer start must succeed");
            persist_and_report(command, &probe)
          },
        }
      };
      EventSourcedBehavior::new(PERSISTENCE_ID, String::new(), on_command, APPEND).into_behavior()
    })
  })
}

fn test_timer_from_setup_behavior(probe: ActorRef<String>) -> Behavior<String> {
  Behaviors::setup(move |_| {
    let probe = probe.clone();
    Behaviors::with_timers(move |timers| {
      timers.start_single_timer("key", SCHEDULED.to_owned(), Duration::ZERO).expect("timer start must succeed");
      let probe = probe.clone();
      let on_command = move |_: &String, command: &String| -> Effect<String, String> {
        if command == SCHEDULED {
          probe.tell(SCHEDULED.to_owned());
          Effect::none().into()
        } else {
          persist_and_report(command, &probe)
        }
      };
      EventSourcedBehavior::new(PERSISTENCE_ID, String::new(), on_command, APPEND).into_behavior()
    })
  })
}

/// `EventSourcedBehaviorTimersSpec.scala:90-97`.
#[test]
fn be_able_to_schedule_message() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(test_behavior(probe.actor_ref().clone()));
  actor.tell("cmd-0".to_owned());
  probe.expect_message(SCHEDULED.to_owned());
}

/// `EventSourcedBehaviorTimersSpec.scala:99-107`.
#[test]
fn not_discard_timer_msg_due_to_stashing() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(test_behavior(probe.actor_ref().clone()));
  actor.tell("cmd-1".to_owned());
  probe.expect_message("cmd-1".to_owned());
  probe.expect_message(SCHEDULED.to_owned());
}

/// `EventSourcedBehaviorTimersSpec.scala:109-124`.
#[test]
fn be_able_to_schedule_message_from_setup() {
  let kit = test_kit();
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(test_timer_from_setup_behavior(probe.actor_ref().clone()));
  probe.expect_message(SCHEDULED.to_owned());

  for n in 1..=20 {
    actor.tell(format!("cmd-{n}"));
  }
  probe.receive_messages(20);

  // Start a new instance that is likely to stash the timer message while it replays.
  kit.spawn(test_timer_from_setup_behavior(probe.actor_ref().clone()));
  probe.expect_message(SCHEDULED.to_owned());
}
