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
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/OOIntroTest.java`.
//!
//! Upstream only compiles its sample. The port runs it on a real system. The
//! `AbstractBehavior` classes are `Behaviors::receive_mut` with the fields of
//! the class as state, inside the `Behaviors::setup` that creates them.

mod support {
  mod chat_room;

  pub(crate) use chat_room::{
    assert_demo_ends_after_the_post, assert_denied_gabbler_stops, assert_posts_reach_every_client, session_name,
    MessagePosted, PostMessage, RoomCommand, SessionCommand, SessionEvent,
  };
}

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

use support::{
  assert_demo_ends_after_the_post, assert_denied_gabbler_stops, assert_posts_reach_every_client, session_name,
  MessagePosted, PostMessage, RoomCommand, SessionCommand, SessionEvent,
};

/// `ChatRoomBehavior` (`OOIntroTest.java:122-159`).
fn chat_room() -> Behavior<RoomCommand> {
  Behaviors::setup(|_| {
    Behaviors::receive_mut(Vec::new(), |sessions: &mut Vec<ActorRef<SessionCommand>>, context, command| {
      match command {
        | RoomCommand::GetSession { screen_name, reply_to: client } => {
          let name = session_name(&screen_name);
          let session = context.spawn(session(context.self_ref(), screen_name, client.clone()), &name);
          // narrow to only expose PostMessage
          client.tell(SessionEvent::SessionGranted { handle: session.narrow() });
          sessions.push(session);
        },
        | RoomCommand::PublishSessionMessage(posted) => {
          for session in sessions.iter() {
            session.tell(SessionCommand::NotifyClient(posted.clone()));
          }
        },
      }
      Behaviors::same()
    })
  })
}

/// `SessionBehavior` (`OOIntroTest.java:161-201`). Its fields never change, so
/// the handler captures them.
fn session(
  room: ActorRef<RoomCommand>,
  screen_name: String,
  client: ActorRef<SessionEvent>,
) -> Behavior<SessionCommand> {
  Behaviors::setup(move |_| {
    let (room, screen_name, client) = (room.clone(), screen_name.clone(), client.clone());
    Behaviors::receive_message_with_same(move |command| match command {
      // from client, publish to others via the room
      | SessionCommand::PostMessage(PostMessage { message }) => {
        room.tell(RoomCommand::PublishSessionMessage(MessagePosted { screen_name: screen_name.clone(), message }));
      },
      // published from the room
      | SessionCommand::NotifyClient(posted) => client.tell(SessionEvent::MessagePosted(posted)),
    })
  })
}

// `ChatRoom` (OOIntroTest.java:39-202).
#[test]
fn a_post_reaches_the_clients_of_all_sessions() {
  assert_posts_reach_every_client(chat_room());
}

// `Gabbler.onSessionDenied` (OOIntroTest.java:226-229).
#[test]
fn a_gabbler_stops_when_its_session_is_denied() {
  assert_denied_gabbler_stops();
}

// `Main` (OOIntroTest.java:247-265).
#[test]
fn the_demo_ends_after_the_gabbler_saw_its_post() {
  assert_demo_ends_after_the_post(chat_room());
}
