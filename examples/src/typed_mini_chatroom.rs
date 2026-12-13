// SPDX-License-Identifier: Apache-2.0

//! Typed chat room shared by the `typed_mini_chatroom` example and its tests.
//!
//! Origin:
//! Pekko v2.0.0 `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/IntroSpec.scala`
//! (`#chatroom-protocol`, `#chatroom-behavior`, `#chatroom-gabbler`)

mod chat_room;
mod gabbler;
mod notify_payload;
mod publish_payload;
mod room_command;
mod session_command;
mod session_event;

pub use chat_room::ChatRoom;
pub use gabbler::Gabbler;
pub use notify_payload::NotifyPayload;
pub use publish_payload::PublishPayload;
pub use room_command::RoomCommand;
pub use session_command::SessionCommand;
pub use session_event::SessionEvent;
