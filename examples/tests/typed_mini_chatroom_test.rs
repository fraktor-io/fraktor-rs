// SPDX-License-Identifier: Apache-2.0

//! `BehaviorTestKit` and `ActorTestKit` / `TestProbe` tests for the typed chat room mini-app.
//!
//! Run:
//! `cargo test -p fraktor-examples --test integration typed_mini_chatroom_test`

use std::sync::{Arc, Mutex};

use fraktor_examples::typed_mini_chatroom::{ChatRoom, Gabbler, RoomCommand, SessionCommand, SessionEvent};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, TestInbox},
};

#[test]
fn gabbler_posts_on_grant_and_stops_after_message_posted() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut kit = BehaviorTestKit::new(Gabbler::behavior(Arc::clone(&log)));
  let session_inbox = TestInbox::<SessionCommand>::new();

  kit.run(SessionEvent::SessionGranted { handle: session_inbox.actor_ref().clone() });
  assert_eq!(session_inbox.receive_all(), vec![SessionCommand::PostMessage { message: String::from("Hello World!") }]);
  assert!(kit.is_alive());

  kit.run(SessionEvent::MessagePosted {
    screen_name: String::from("ol' Gabbler"),
    message: String::from("Hello World!"),
  });
  assert!(!kit.is_alive());
  assert_eq!(log.lock().expect("log lock").as_slice(), &["message has been posted by 'ol' Gabbler': Hello World!"]);
}

#[test]
fn gabbler_stops_when_session_is_denied() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let mut kit = BehaviorTestKit::new(Gabbler::behavior(Arc::clone(&log)));

  kit.run(SessionEvent::SessionDenied { reason: String::from("room is full") });
  assert!(!kit.is_alive());
  assert_eq!(log.lock().expect("log lock").as_slice(), &["cannot start chat room session: room is full"]);
}

#[test]
fn chat_room_broadcasts_posted_message_to_all_sessions() {
  let kit = ActorTestKit::new("ChatRoomMiniAppTest");
  let room = kit.spawn(ChatRoom::behavior());
  let alice = kit.create_test_probe::<SessionEvent>();
  let bob = kit.create_test_probe::<SessionEvent>();

  room.tell(RoomCommand::GetSession { screen_name: String::from("alice"), reply_to: alice.actor_ref().clone() });
  room.tell(RoomCommand::GetSession { screen_name: String::from("bob"), reply_to: bob.actor_ref().clone() });

  let alice_handle = match alice.receive_message() {
    | SessionEvent::SessionGranted { handle } => handle,
    | other => panic!("expected SessionGranted for alice, got {other:?}"),
  };
  assert!(matches!(bob.receive_message(), SessionEvent::SessionGranted { .. }));

  alice_handle.tell(SessionCommand::PostMessage { message: String::from("hello from alice") });

  let expected =
    SessionEvent::MessagePosted { screen_name: String::from("alice"), message: String::from("hello from alice") };
  alice.expect_message(expected.clone());
  bob.expect_message(expected);
}

#[test]
fn chat_room_grants_session_for_blank_screen_name() {
  let kit = ActorTestKit::new("ChatRoomBlankNameTest");
  let room = kit.spawn(ChatRoom::behavior());
  let client = kit.create_test_probe::<SessionEvent>();

  room.tell(RoomCommand::GetSession { screen_name: String::from(" "), reply_to: client.actor_ref().clone() });

  match client.receive_message() {
    | SessionEvent::SessionGranted { handle } => assert_eq!(handle.path().name(), "+"),
    | other => panic!("expected SessionGranted for a blank screen name, got {other:?}"),
  }
}

#[test]
fn chat_room_fails_on_empty_screen_name() {
  let kit = ActorTestKit::new("ChatRoomEmptyNameTest");
  let room = kit.spawn(ChatRoom::behavior());
  let client = kit.create_test_probe::<SessionEvent>();

  room.tell(RoomCommand::GetSession { screen_name: String::new(), reply_to: client.actor_ref().clone() });

  client.expect_terminated(&room);
}
