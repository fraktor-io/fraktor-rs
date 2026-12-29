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
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the chat room samples of `IntroTest`, `OOIntroTest` and
//! `OnMessageIntroTest` of Apache Pekko v2.0.0 have in common: the protocol,
//! the gabbler and the guardian
//! (`actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/IntroTest.java:221-292`,
//! `:366-424`, `OOIntroTest.java:42-113`, `:207-265`,
//! `OnMessageIntroTest.java:42-67`, `:203-261`).
//!
//! The samples differ in how they write the chat room and its sessions, so
//! each test file defines these and passes its room to the checks here.

use std::sync::Arc;

use fraktor_actor::adaptor::{attach_wait_driver, ChannelBoundary};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestKitSettings,
};

pub(crate) enum RoomCommand {
  GetSession { screen_name: String, reply_to: ActorRef<SessionEvent> },
  PublishSessionMessage(MessagePosted),
}

#[derive(Debug, PartialEq)]
pub(crate) enum SessionEvent {
  SessionGranted { handle: ActorRef<PostMessage> },
  SessionDenied { reason: String },
  MessagePosted(MessagePosted),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MessagePosted {
  pub(crate) screen_name: String,
  pub(crate) message: String,
}

pub(crate) enum SessionCommand {
  PostMessage(PostMessage),
  NotifyClient(MessagePosted),
}

pub(crate) struct PostMessage {
  pub(crate) message: String,
}

impl From<PostMessage> for SessionCommand {
  fn from(message: PostMessage) -> Self {
    Self::PostMessage(message)
  }
}

/// The name of the session actor of `screen_name`, in the form encoding that
/// `URLEncoder.encode(screenName, "UTF-8")` gives.
pub(crate) fn session_name(screen_name: &str) -> String {
  screen_name
    .bytes()
    .map(|byte| match byte {
      | b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => char::from(byte).to_string(),
      | b' ' => "+".to_owned(),
      | other => format!("%{other:02X}"),
    })
    .collect()
}

/// `Gabbler` (`IntroTest.java:366-401`, `OOIntroTest.java:207-242`). It has no
/// fields, so its functional and its `AbstractBehavior` form are the same here.
fn gabbler() -> Behavior<SessionEvent> {
  Behaviors::receive(|context, event| match event {
    | SessionEvent::SessionDenied { reason } => {
      context.log().info(&format!("cannot start chat room session: {reason}"));
      Behaviors::stopped()
    },
    | SessionEvent::SessionGranted { handle } => {
      handle.tell(PostMessage { message: "Hello World!".to_owned() });
      Behaviors::same()
    },
    | SessionEvent::MessagePosted(MessagePosted { screen_name, message }) => {
      context.log().info(&format!("message has been posted by '{screen_name}': {message}"));
      Behaviors::stopped()
    },
  })
}

/// `Main` (`IntroTest.java:406-419`, `OOIntroTest.java:247-260`).
fn main(chat_room: Behavior<RoomCommand>) -> Behavior<()> {
  Behaviors::setup(move |context| {
    let chat_room = context.spawn(chat_room.clone(), "chatRoom");
    let gabbler = context.spawn(gabbler(), "gabbler");
    context.watch(&gabbler);
    chat_room.tell(RoomCommand::GetSession { screen_name: "ol’ Gabbler".to_owned(), reply_to: gabbler });

    Behaviors::receive_signal(|_, signal| match signal.terminated() {
      | Some(_) => Behaviors::stopped(),
      | None => Behaviors::unhandled(),
    })
  })
}

fn join(room: &ActorRef<RoomCommand>, screen_name: &str, client: &TestProbe<SessionEvent>) -> ActorRef<PostMessage> {
  room.tell(RoomCommand::GetSession { screen_name: screen_name.to_owned(), reply_to: client.actor_ref().clone() });
  match client.receive_message() {
    | SessionEvent::SessionGranted { handle } => handle,
    | other => panic!("the room grants every session, got {other:?}"),
  }
}

/// Checks that `chat_room` gives each client a session of its own, named after
/// the client, and that a post through one session reaches all clients.
pub(crate) fn assert_posts_reach_every_client(chat_room: Behavior<RoomCommand>) {
  let mut kit = ActorTestKit::new("ChatRoom");
  let room = kit.spawn_named(chat_room, "chatRoom");
  let clients = [kit.create_test_probe::<SessionEvent>(), kit.create_test_probe::<SessionEvent>()];
  let gabbler = join(&room, "ol’ Gabbler", &clients[0]);
  let listener = join(&room, "listener", &clients[1]);
  assert_eq!(gabbler.path().name(), "ol%E2%80%99+Gabbler");
  assert_eq!(gabbler.path().parent(), *room.path());

  for (session, screen_name, message) in
    [(&gabbler, "ol’ Gabbler", "Hello World!"), (&listener, "listener", "Hello Gabbler!")]
  {
    session.tell(PostMessage { message: message.to_owned() });
    for client in &clients {
      client.expect_message(SessionEvent::MessagePosted(MessagePosted {
        screen_name: screen_name.to_owned(),
        message: message.to_owned(),
      }));
    }
  }
  kit.shutdown_test_kit();
}

/// Checks that the gabbler logs its own post, which comes back from
/// `chat_room`, and that the guardian ends the system after it.
pub(crate) fn assert_demo_ends_after_the_post(chat_room: Behavior<RoomCommand>) {
  let mut kit = ActorTestKit::new("ChatRoom");
  LoggingTestKit::info("message has been posted by 'ol’ Gabbler': Hello World!").expect(kit.system(), || {
    kit.spawn(main(chat_room.clone()));
  });
  kit.shutdown_test_kit();

  let system = ActorSystem::new(main(chat_room), "ChatRoomDemo", Arc::new(ChannelBoundary::new()));
  attach_wait_driver(system.classic());
  system.when_terminated().await_result(TestKitSettings::new().default_actor_system_shutdown_timeout());
}

/// Checks that a gabbler whose session is denied logs the reason and stops.
/// No room of the samples denies a session.
pub(crate) fn assert_denied_gabbler_stops() {
  let mut kit = ActorTestKit::new("ChatRoom");
  let gabbler = kit.spawn(gabbler());
  LoggingTestKit::info("cannot start chat room session: the room is full").expect(kit.system(), || {
    gabbler.tell(SessionEvent::SessionDenied { reason: "the room is full".to_owned() });
  });
  kit.create_test_probe::<()>().expect_terminated(&gabbler);
  kit.shutdown_test_kit();
}
