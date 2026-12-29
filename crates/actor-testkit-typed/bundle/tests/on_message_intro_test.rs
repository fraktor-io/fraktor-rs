// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/java/jdocs/org/apache/pekko/typed/OnMessageIntroTest.java`.
//!
//! Upstream only compiles its sample. The port runs it on a real system. The
//! `AbstractMatchingBehavior` classes, which handle every message in one
//! `onMessage`, are implementations of `ExtensibleBehavior`, the trait that
//! `AbstractMatchingBehavior` extends upstream. An `ExtensibleBehavior` is
//! given its context on each call and does not keep it. The enums are closed
//! as the sealed interfaces are, so the compiler proves the `match` complete
//! and the trailing `Behaviors.unhandled()` of upstream has no counterpart.

mod support {
  mod chat_room;

  pub(crate) use chat_room::{
    assert_demo_ends_after_the_post, assert_denied_gabbler_stops, assert_posts_reach_every_client, session_name,
    MessagePosted, PostMessage, RoomCommand, SessionCommand, SessionEvent,
  };
}

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
};

use support::{
  assert_demo_ends_after_the_post, assert_denied_gabbler_stops, assert_posts_reach_every_client, session_name,
  MessagePosted, PostMessage, RoomCommand, SessionCommand, SessionEvent,
};

/// `ChatRoomBehavior` (`OnMessageIntroTest.java:76-137`).
#[derive(Default)]
struct ChatRoom {
  sessions: Mutex<Vec<ActorRef<SessionCommand>>>,
}

impl ChatRoom {
  fn create() -> Behavior<RoomCommand> {
    Behaviors::setup(|_| Behavior::from_extensible(Arc::new(Self::default())))
  }

  fn on_get_session(
    &self,
    context: &mut dyn ActorContext<RoomCommand>,
    screen_name: String,
    client: ActorRef<SessionEvent>,
  ) -> Behavior<RoomCommand> {
    let name = session_name(&screen_name);
    let session = context.spawn(Session::create(context.self_ref(), screen_name, client.clone()), &name);
    // narrow to only expose PostMessage
    client.tell(SessionEvent::SessionGranted { handle: session.narrow() });
    self.sessions.lock().expect("lock sessions").push(session);
    Behaviors::same()
  }

  fn on_publish_session_message(&self, posted: &MessagePosted) -> Behavior<RoomCommand> {
    let sessions = self.sessions.lock().expect("lock sessions").clone();
    for session in sessions {
      session.tell(SessionCommand::NotifyClient(posted.clone()));
    }
    Behaviors::same()
  }
}

impl ExtensibleBehavior<RoomCommand> for ChatRoom {
  fn receive(
    &self,
    context: &mut dyn ActorContext<RoomCommand>,
    message: RoomCommand,
  ) -> Result<Behavior<RoomCommand>, ActorError> {
    Ok(match message {
      | RoomCommand::GetSession { screen_name, reply_to } => self.on_get_session(context, screen_name, reply_to),
      | RoomCommand::PublishSessionMessage(posted) => self.on_publish_session_message(&posted),
    })
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<RoomCommand>,
    signal: &Signal,
  ) -> Result<Behavior<RoomCommand>, ActorError> {
    Ok(on_signal(signal))
  }
}

/// `SessionBehavior` (`OnMessageIntroTest.java:139-196`).
struct Session {
  room: ActorRef<RoomCommand>,
  screen_name: String,
  client: ActorRef<SessionEvent>,
}

impl Session {
  fn create(
    room: ActorRef<RoomCommand>,
    screen_name: String,
    client: ActorRef<SessionEvent>,
  ) -> Behavior<SessionCommand> {
    Behaviors::setup(move |_| {
      Behavior::from_extensible(Arc::new(Self {
        room: room.clone(),
        screen_name: screen_name.clone(),
        client: client.clone(),
      }))
    })
  }
}

impl ExtensibleBehavior<SessionCommand> for Session {
  fn receive(
    &self,
    _context: &mut dyn ActorContext<SessionCommand>,
    message: SessionCommand,
  ) -> Result<Behavior<SessionCommand>, ActorError> {
    match message {
      // from client, publish to others via the room
      | SessionCommand::PostMessage(PostMessage { message }) => self
        .room
        .tell(RoomCommand::PublishSessionMessage(MessagePosted { screen_name: self.screen_name.clone(), message })),
      // published from the room
      | SessionCommand::NotifyClient(posted) => self.client.tell(SessionEvent::MessagePosted(posted)),
    }
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _context: &mut dyn ActorContext<SessionCommand>,
    signal: &Signal,
  ) -> Result<Behavior<SessionCommand>, ActorError> {
    Ok(on_signal(signal))
  }
}

/// The `onSignal` that `AbstractMatchingBehavior` provides
/// (`AbstractMatchingBehavior.scala:63-68`).
fn on_signal<T: 'static>(signal: &Signal) -> Behavior<T> {
  match signal {
    | Signal::MessageAdaptionFailure(_) => Behaviors::unhandled(),
    | _ => Behaviors::same(),
  }
}

// `ChatRoom` (OnMessageIntroTest.java:39-197).
#[test]
fn a_post_reaches_the_clients_of_all_sessions() {
  assert_posts_reach_every_client(ChatRoom::create());
}

// `Gabbler.onSessionDenied` (OnMessageIntroTest.java:222-225).
#[test]
fn a_gabbler_stops_when_its_session_is_denied() {
  assert_denied_gabbler_stops();
}

// `Main` (OnMessageIntroTest.java:243-261).
#[test]
fn the_demo_ends_after_the_gabbler_saw_its_post() {
  assert_demo_ends_after_the_post(ChatRoom::create());
}
