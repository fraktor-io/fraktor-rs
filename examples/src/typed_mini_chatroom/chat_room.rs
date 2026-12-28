// SPDX-License-Identifier: Apache-2.0

//! Chat room actor that spawns one session child per client.

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

use super::{NotifyPayload, PublishPayload, RoomCommand, SessionCommand, SessionEvent};

/// Chat room that spawns one session child per client and broadcasts posted messages.
pub struct ChatRoom;

impl ChatRoom {
  /// Returns the behavior of an empty chat room.
  ///
  /// Like Pekko, an empty screen name makes the session spawn fail, which fails the room.
  #[must_use]
  pub fn behavior() -> Behavior<RoomCommand> {
    chat_room(Vec::new())
  }
}

fn chat_room(sessions: Vec<ActorRef<SessionCommand>>) -> Behavior<RoomCommand> {
  Behaviors::receive(move |ctx, command| match command {
    | RoomCommand::GetSession { screen_name, reply_to } => {
      let encoded_name = encode_actor_name(&screen_name);
      let session_ref = ctx.spawn(session(ctx.self_ref(), screen_name, reply_to.clone()), &encoded_name);
      reply_to.tell(SessionEvent::SessionGranted { handle: session_ref.clone() });
      let mut next_sessions = sessions.clone();
      next_sessions.push(session_ref);
      chat_room(next_sessions)
    },
    | RoomCommand::PublishSessionMessage(payload) => {
      let notification =
        SessionCommand::NotifyClient(NotifyPayload { screen_name: payload.screen_name, message: payload.message });
      for session_ref in &sessions {
        session_ref.tell(notification.clone());
      }
      Behaviors::same()
    },
  })
}

fn session(
  room: ActorRef<RoomCommand>,
  screen_name: String,
  client: ActorRef<SessionEvent>,
) -> Behavior<SessionCommand> {
  Behaviors::receive_message(move |command| match command {
    | SessionCommand::PostMessage { message } => {
      room.tell(RoomCommand::PublishSessionMessage(PublishPayload { screen_name: screen_name.clone(), message }));
      Behaviors::same()
    },
    | SessionCommand::NotifyClient(payload) => {
      client.tell(SessionEvent::MessagePosted { screen_name: payload.screen_name, message: payload.message });
      Behaviors::same()
    },
  })
}

fn encode_actor_name(screen_name: &str) -> String {
  let mut encoded = String::with_capacity(screen_name.len());
  for byte in screen_name.as_bytes() {
    match byte {
      | b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'*' => encoded.push(char::from(*byte)),
      | b' ' => encoded.push('+'),
      | other => encoded.push_str(&format!("%{other:02X}")),
    }
  }
  encoded
}
