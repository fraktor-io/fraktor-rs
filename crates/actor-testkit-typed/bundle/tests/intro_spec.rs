// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0 (`9fbd2283b1cf701c90a1223bf621942c191db61f`),
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala`
//! (2 cases).
//!
//! The parts that this spec shares with `OOIntroSpec` are in
//! `support/chat_sample.rs`. `CustomDispatchersExample` and the `main`
//! methods are documentation snippets that no case runs, so they are left out.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::{logging_test_kit::LoggingTestKit, TestKitSettings};

use crate::support::{
  assert_chat_ends, url_encode, MessagePosted, PostMessage, PublishSessionMessage, RoomCommand, SessionCommand,
  SessionEvent,
};

struct Greet {
  whom: String,
  reply_to: ActorRef<Greeted>,
}

struct Greeted {
  whom: String,
  from: ActorRef<Greet>,
}

/// `HelloWorld` (`IntroSpec.scala:38-50`).
fn hello_world() -> Behavior<Greet> {
  Behaviors::receive(|context, Greet { whom, reply_to }| {
    context.log().info(&format!("Hello {whom}!"));
    reply_to.tell(Greeted { whom, from: context.self_ref() });
    Behaviors::same()
  })
}

/// `HelloWorldBot` (`IntroSpec.scala:54-74`).
fn hello_world_bot(greeting_counter: u32, max: u32) -> Behavior<Greeted> {
  Behaviors::receive(move |context, Greeted { whom, from }| {
    let n = greeting_counter + 1;
    context.log().info(&format!("Greeting {n} for {whom}"));
    if n == max {
      Behaviors::stopped()
    } else {
      from.tell(Greet { whom, reply_to: context.self_ref() });
      hello_world_bot(n, max)
    }
  })
}

struct SayHello(&'static str);

/// `HelloWorldMain` (`IntroSpec.scala:78-91`).
fn hello_world_main() -> Behavior<SayHello> {
  Behaviors::setup(|context| {
    let greeter = context.spawn(hello_world(), "greeter");

    Behaviors::receive(move |context, SayHello(name)| {
      let reply_to = context.spawn(hello_world_bot(0, 3), name);
      greeter.tell(Greet { whom: name.to_owned(), reply_to });
      Behaviors::same()
    })
  })
}

/// `ChatRoom` (`IntroSpec.scala:156-174`).
fn chat_room(sessions: Vec<ActorRef<SessionCommand>>) -> Behavior<RoomCommand> {
  Behaviors::receive(move |context, command| match command {
    | RoomCommand::GetSession { screen_name, reply_to: client } => {
      // create a child actor for further interaction with the client
      let name = url_encode(&screen_name);
      let session = context.spawn(session(context.self_ref().narrow(), screen_name, client.clone()), &name);
      client.tell(SessionEvent::SessionGranted { handle: session.narrow() });
      let mut next = vec![session];
      next.extend(sessions.iter().cloned());
      chat_room(next)
    },
    | RoomCommand::PublishSessionMessage(PublishSessionMessage { screen_name, message }) => {
      let posted = MessagePosted { screen_name, message };
      for session in &sessions {
        session.tell(SessionCommand::NotifyClient(posted.clone()));
      }
      Behaviors::same()
    },
  })
}

/// The session of one client (`IntroSpec.scala:176-189`).
fn session(
  room: ActorRef<PublishSessionMessage>,
  screen_name: String,
  client: ActorRef<SessionEvent>,
) -> Behavior<SessionCommand> {
  Behaviors::receive_message_with_same(move |command| match command {
    | SessionCommand::PostMessage(PostMessage { message }) => {
      // from client, publish to others via the room
      room.tell(PublishSessionMessage { screen_name: screen_name.clone(), message });
    },
    // published from the room
    | SessionCommand::NotifyClient(posted) => client.tell(SessionEvent::MessagePosted(posted)),
  })
}

// "Intro sample" must "say hello" (IntroSpec.scala:248-261).
//
// The original sleeps 500 ms, checks nothing, and notes that the sample "will
// not fail if too short". The port waits for the last greeting of each bot
// instead, so it does not depend on the time and fails when a bot stops early.
#[test]
fn intro_sample_must_say_hello() {
  let system = ActorSystem::new(hello_world_main(), "hello", Arc::new(ChannelBoundary::new()));
  system.classic().attach_wait_driver();

  LoggingTestKit::info("Greeting 3 for World").expect(&system, || {
    LoggingTestKit::info("Greeting 3 for Pekko").expect(&system, || {
      system.tell(SayHello("World"));
      system.tell(SayHello("Pekko"));
    });
  });

  system.terminate().await_result(TestKitSettings::new().default_actor_system_shutdown_timeout());
}

// "Intro sample" must "chat" (IntroSpec.scala:263-266).
#[test]
fn intro_sample_must_chat() {
  assert_chat_ends(chat_room(Vec::new()));
}
