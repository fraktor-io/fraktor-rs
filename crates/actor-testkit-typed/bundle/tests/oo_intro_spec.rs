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
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/OOIntroSpec.scala`
//! (1 case).
//!
//! The original's `AbstractBehavior` classes are `Behaviors::receive_mut`
//! inside `Behaviors::setup`. The parts that this spec shares with
//! `IntroSpec` are in `support/chat_sample.rs`.

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

use crate::support::{
  assert_chat_ends, url_encode, MessagePosted, PostMessage, PublishSessionMessage, RoomCommand, SessionCommand,
  SessionEvent,
};

/// `ChatRoomBehavior` (`OOIntroSpec.scala:58-80`), with its sessions as state.
fn chat_room() -> Behavior<RoomCommand> {
  Behaviors::setup(|_| {
    Behaviors::receive_mut(Vec::new(), |sessions: &mut Vec<ActorRef<SessionCommand>>, context, command| {
      match command {
        | RoomCommand::GetSession { screen_name, reply_to: client } => {
          let name = url_encode(&screen_name);
          let session = context.spawn(session(context.self_ref().narrow(), screen_name, client.clone()), &name);
          client.tell(SessionEvent::SessionGranted { handle: session.narrow() });
          sessions.insert(0, session);
        },
        | RoomCommand::PublishSessionMessage(PublishSessionMessage { screen_name, message }) => {
          let posted = MessagePosted { screen_name, message };
          for session in sessions.iter() {
            session.tell(SessionCommand::NotifyClient(posted.clone()));
          }
        },
      }
      Behaviors::same()
    })
  })
}

/// `SessionBehavior` (`OOIntroSpec.scala:82-108`), with its fields as state.
fn session(
  room: ActorRef<PublishSessionMessage>,
  screen_name: String,
  client: ActorRef<SessionEvent>,
) -> Behavior<SessionCommand> {
  Behaviors::setup(move |_| {
    let fields = (room.clone(), screen_name.clone(), client.clone());
    Behaviors::receive_mut_message_with_same(fields, |(room, screen_name, client), command| match command {
      | SessionCommand::PostMessage(PostMessage { message }) => {
        // from client, publish to others via the room
        room.tell(PublishSessionMessage { screen_name: screen_name.clone(), message });
      },
      // published from the room
      | SessionCommand::NotifyClient(posted) => client.tell(SessionEvent::MessagePosted(posted)),
    })
  })
}

// "Intro sample" must "chat" (OOIntroSpec.scala:164-167).
#[test]
fn intro_sample_must_chat() {
  assert_chat_ends(chat_room());
}
