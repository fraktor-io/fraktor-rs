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

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/org/apache/pekko/actor/typed/javadsl/WatchTest.java`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::Done;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  pattern::AskPattern,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `RunTest` (`WatchTest.java:40-46`).
struct RunTest {
  reply_to: ActorRef<Done>,
}

/// `Stop` (`WatchTest.java:48`).
struct Stop;

/// The subclasses of `Message` (`WatchTest.java:38-50`).
#[derive(PartialEq)]
enum Message {
  RunTest(ActorRef<Done>),
  CustomTerminationMessage,
}

/// `exitingActor` (`WatchTest.java:54-59`).
fn exiting_actor() -> Behavior<Stop> {
  Behaviors::receive(|_, Stop| Behaviors::stopped())
}

/// `waitingForTermination` (`WatchTest.java:61-70`).
fn waiting_for_termination(reply_when_terminated: ActorRef<Done>) -> Behavior<RunTest> {
  Behaviors::receive_with_signal(
    |_, _| Behaviors::unhandled(),
    move |_, signal| {
      if matches!(signal, Signal::Terminated(_)) {
        reply_when_terminated.tell(Done);
      }
      Behaviors::same()
    },
  )
}

/// `waitingForMessage` (`WatchTest.java:72-82`).
fn waiting_for_message(reply_when_received: ActorRef<Done>) -> Behavior<Message> {
  Behaviors::receive(move |_, message| match message {
    | Message::CustomTerminationMessage => {
      reply_when_received.tell(Done);
      Behaviors::same()
    },
    | Message::RunTest(_) => Behaviors::unhandled(),
  })
}

/// Asks `exiting` to run its test and waits for the answer, with the limits
/// of the original (`WatchTest.java:52, 101-103, 125-127`).
fn ask_to_run<M: Send + 'static>(
  kit: &ActorTestKit,
  exiting: &ActorRef<M>,
  run_test: impl FnOnce(ActorRef<Done>) -> M,
) -> Done {
  let settings = kit.test_kit_settings();
  let timeout = settings.dilated(Duration::from_secs(5));
  AskPattern::ask(exiting, timeout, kit.system().scheduler().as_ref(), run_test)
    .await_result(settings.dilated(Duration::from_secs(3)))
}

// `shouldWatchTerminatingActor` (`WatchTest.java:84-104`)
#[test]
fn should_watch_terminating_actor() {
  let kit = ActorTestKit::new("WatchTest");
  let exiting = Behaviors::receive(|context, message: RunTest| {
    let watched = context.spawn(exiting_actor(), "exitingActor");
    context.watch(&watched);
    watched.tell(Stop);
    waiting_for_termination(message.reply_to)
  });
  let exiting_ref = kit.spawn(exiting);

  assert_eq!(ask_to_run(&kit, &exiting_ref, |reply_to| RunTest { reply_to }), Done);
}

// `shouldWatchWithCustomMessage` (`WatchTest.java:106-128`)
#[test]
fn should_watch_with_custom_message() {
  let kit = ActorTestKit::new("WatchTest");
  let exiting = Behaviors::receive(|context, message| match message {
    | Message::RunTest(reply_to) => {
      let watched = context.spawn(exiting_actor(), "exitingActor");
      context.watch_with(&watched, Message::CustomTerminationMessage);
      watched.tell(Stop);
      waiting_for_message(reply_to)
    },
    | Message::CustomTerminationMessage => Behaviors::unhandled(),
  });
  let exiting_ref = kit.spawn(exiting);

  assert_eq!(ask_to_run(&kit, &exiting_ref, Message::RunTest), Done);
}
