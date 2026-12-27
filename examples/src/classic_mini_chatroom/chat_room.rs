// SPDX-License-Identifier: Apache-2.0

//! Classic chat room coordinator, per-session child actor, and gabbler client factories.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props, Terminated},
  message::Message,
};

use super::{RoomCommand, SessionCommand, SessionEvent};

/// Factory for the classic chat room coordinator and gabbler client actors.
pub struct ChatRoom;

impl ChatRoom {
  /// Returns [`Props`] for an empty chat room coordinator.
  #[must_use]
  pub fn props() -> Props {
    Props::new(ChatRoomActor::default)
  }

  /// Returns [`Props`] for a gabbler client that posts one message and stops.
  #[must_use]
  pub fn gabbler_props(log: Arc<Mutex<Vec<String>>>) -> Props {
    Props::new(move || GabblerActor { log: Arc::clone(&log) })
  }
}

struct PublishSessionMessage(String, String);

#[derive(Clone)]
struct NotifyClient(String, String);

#[derive(Default)]
struct ChatRoomActor {
  sessions: Vec<ActorRef>,
}

impl Actor for ChatRoomActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(RoomCommand::GetSession { screen_name }) = message.downcast_ref::<RoomCommand>() {
      let reply_to = ctx.sender();
      let encoded = encode_actor_name(screen_name);
      let event = if encoded.is_empty() {
        SessionEvent::SessionDenied { reason: "empty screen name".into() }
      } else if ctx.child(&encoded).is_some() {
        SessionEvent::SessionDenied { reason: format!("screen name already taken: {screen_name}") }
      } else {
        let (room, name, client) = (ctx.self_ref(), screen_name.clone(), reply_to.clone());
        let props = Props::new(move || SessionActor { room: room.clone(), name: name.clone(), client: client.clone() });
        match ctx.actor_of(props, &encoded) {
          | Ok(handle) => {
            ctx.watch(&handle)?;
            self.sessions.push(handle.clone());
            SessionEvent::SessionGranted { handle }
          },
          | Err(_) => SessionEvent::SessionDenied { reason: "invalid screen name".into() },
        }
      };
      reply_to.tell(event, ctx.self_ref());
    } else if let Some(PublishSessionMessage(screen_name, text)) = message.downcast_ref::<PublishSessionMessage>() {
      let notice = NotifyClient(screen_name.clone(), text.clone());
      for session_ref in &self.sessions {
        session_ref.tell(notice.clone(), ctx.self_ref());
      }
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.sessions.retain(|session| session != terminated.target());
    }
    Ok(())
  }
}

struct SessionActor {
  room: ActorRef,
  name: String,
  client: ActorRef,
}

impl Actor for SessionActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(SessionCommand::PostMessage { message }) = message.downcast_ref::<SessionCommand>() {
      self.room.tell(PublishSessionMessage(self.name.clone(), message.clone()), ctx.self_ref());
    } else if let Some(NotifyClient(screen_name, text)) = message.downcast_ref::<NotifyClient>() {
      let event = SessionEvent::MessagePosted { screen_name: screen_name.clone(), message: text.clone() };
      self.client.tell(event, ctx.self_ref());
    }
    Ok(())
  }
}

struct GabblerActor {
  log: Arc<Mutex<Vec<String>>>,
}

impl Actor for GabblerActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let line = match message.downcast_ref::<SessionEvent>() {
      | Some(SessionEvent::SessionDenied { reason }) => format!("cannot start chat room session: {reason}"),
      | Some(SessionEvent::MessagePosted { screen_name, message }) => {
        format!("message has been posted by '{screen_name}': {message}")
      },
      | Some(SessionEvent::SessionGranted { handle }) => {
        handle.tell(SessionCommand::PostMessage { message: "Hello World!".into() }, ctx.self_ref());
        return Ok(());
      },
      | None => return Ok(()),
    };
    if let Ok(mut lines) = self.log.lock() {
      lines.push(line);
    }
    ctx.stop(&ctx.self_ref());
    Ok(())
  }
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
