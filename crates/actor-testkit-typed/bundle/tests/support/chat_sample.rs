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

//! The chat room protocol, the gabbler, and the guardian that `IntroSpec` and
//! `OOIntroSpec` of Pekko v2.0.0 share
//! (`actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala:133-239`,
//! `OOIntroSpec.scala:35-155`). The two specs differ only in the chat room
//! behavior, which [`main`] takes as an argument.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal},
};
use fraktor_testkit_typed::TestKitSettings;

pub(crate) enum RoomCommand {
  GetSession { screen_name: String, reply_to: ActorRef<SessionEvent> },
  PublishSessionMessage(PublishSessionMessage),
}

pub(crate) struct PublishSessionMessage {
  pub(crate) screen_name: String,
  pub(crate) message: String,
}

impl From<PublishSessionMessage> for RoomCommand {
  fn from(message: PublishSessionMessage) -> Self {
    Self::PublishSessionMessage(message)
  }
}

pub(crate) enum SessionEvent {
  SessionGranted {
    handle: ActorRef<PostMessage>,
  },
  #[expect(dead_code, reason = "the original's room never denies a session either; the gabbler handles the event")]
  SessionDenied {
    reason: String,
  },
  MessagePosted(MessagePosted),
}

#[derive(Clone)]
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

/// `URLEncoder.encode(screenName, UTF_8)`, which names the session actors.
pub(crate) fn url_encode(text: &str) -> String {
  text
    .bytes()
    .map(|byte| match byte {
      | b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'.' | b'-' | b'*' | b'_' => char::from(byte).to_string(),
      | b' ' => "+".to_owned(),
      | other => format!("%{other:02X}"),
    })
    .collect()
}

/// `Gabbler` (`IntroSpec.scala:196-216`, `OOIntroSpec.scala:115-133`).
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

/// `Main` (`IntroSpec.scala:220-238`, `OOIntroSpec.scala:136-154`).
fn main(chat_room: Behavior<RoomCommand>) -> Behavior<()> {
  Behaviors::setup(move |context| {
    let chat_room = context.spawn(chat_room.clone(), "chatroom");
    let gabbler_ref = context.spawn(gabbler(), "gabbler");
    context.watch(&gabbler_ref);
    chat_room.tell(RoomCommand::GetSession { screen_name: "ol’ Gabbler".to_owned(), reply_to: gabbler_ref });

    Behaviors::receive_signal(|_, signal| match signal {
      | Signal::Terminated(_) => Behaviors::stopped(),
      | _ => Behaviors::unhandled(),
    })
  })
}

/// Runs the chat with `chat_room` and waits until the system has terminated,
/// for the `DefaultTimeout` that is the patience of `futureValue`
/// (`ScalaTestWithActorTestKit.scala:98-99`).
pub(crate) fn assert_chat_ends(chat_room: Behavior<RoomCommand>) {
  let system = ActorSystem::new(main(chat_room), "ChatRoomDemo", Arc::new(ChannelBoundary::new()));
  system.classic().attach_wait_driver();
  system.when_terminated().await_result(TestKitSettings::new().default_timeout());
}
