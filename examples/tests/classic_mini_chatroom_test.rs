// SPDX-License-Identifier: Apache-2.0

//! `FraktorSpec` and `TestProbe` integration tests for `classic_mini_chatroom`.

use std::{
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_examples::classic_mini_chatroom::{ChatRoom, RoomCommand, SessionCommand, SessionEvent};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};

#[test]
fn gabbler_posts_on_grant_and_stops_on_posted_or_denied() {
  let mut spec = FraktorSpec::new("ClassicChatRoomGabblerTest");
  let settings = spec.test_kit_settings();
  let log = Arc::new(Mutex::new(Vec::new()));
  let room = spec.system_mut().actor_of(ChatRoom::props());
  let gabbler = spec.system_mut().actor_of(ChatRoom::gabbler_props(Arc::clone(&log)));
  let mut watcher = TestProbe::with_settings(spec.system_mut(), settings);
  watcher.watch(&gabbler);

  room.tell(RoomCommand::GetSession { screen_name: "ol' Gabbler".into() }, gabbler.clone());
  assert_eq!(watcher.expect_msg_terminated_within(Duration::from_secs(3)).target(), &gabbler);
  assert_eq!(log.lock().expect("log lock").as_slice(), &["message has been posted by 'ol' Gabbler': Hello World!"]);

  let denied_log = Arc::new(Mutex::new(Vec::new()));
  let denied = spec.system_mut().actor_of(ChatRoom::gabbler_props(Arc::clone(&denied_log)));
  watcher.watch(&denied);
  watcher.send(&denied, SessionEvent::SessionDenied { reason: "room is full".into() });
  assert_eq!(watcher.expect_msg_terminated_within(Duration::from_secs(3)).target(), &denied);
  assert_eq!(denied_log.lock().expect("log lock").as_slice(), &["cannot start chat room session: room is full"]);
}

#[test]
fn chat_room_broadcasts_and_validates_screen_names() {
  let mut spec = FraktorSpec::new("ClassicChatRoomValidationTest");
  let settings = spec.test_kit_settings();
  let room = spec.system_mut().actor_of(ChatRoom::props());
  let mut blank = TestProbe::with_settings(spec.system_mut(), settings);
  let mut alice = TestProbe::with_settings(spec.system_mut(), settings);
  let mut bob = TestProbe::with_settings(spec.system_mut(), settings);

  blank.send(&room, RoomCommand::GetSession { screen_name: String::new() });
  assert_eq!(
    blank.expect_msg_type::<SessionEvent>(),
    SessionEvent::SessionDenied { reason: "empty screen name".into() }
  );
  blank.send(&room, RoomCommand::GetSession { screen_name: " ".into() });
  match blank.expect_msg_type::<SessionEvent>() {
    | SessionEvent::SessionGranted { handle } => assert_eq!(handle.path().name(), "+"),
    | other => panic!("expected SessionGranted for blank screen name, got {other:?}"),
  }
  blank.send(&room, RoomCommand::GetSession { screen_name: " ".into() });
  assert_eq!(
    blank.expect_msg_type::<SessionEvent>(),
    SessionEvent::SessionDenied { reason: "screen name already taken:  ".into() }
  );

  alice.send(&room, RoomCommand::GetSession { screen_name: "alice".into() });
  bob.send(&room, RoomCommand::GetSession { screen_name: "bob".into() });
  let SessionEvent::SessionGranted { handle: alice_handle } = alice.expect_msg_type::<SessionEvent>() else {
    panic!("expected SessionGranted for alice");
  };
  assert!(matches!(bob.expect_msg_type::<SessionEvent>(), SessionEvent::SessionGranted { .. }));

  alice.send(&alice_handle, SessionCommand::PostMessage { message: "hello from alice".into() });
  let expected = SessionEvent::MessagePosted { screen_name: "alice".into(), message: "hello from alice".into() };
  assert_eq!(blank.expect_msg_type::<SessionEvent>(), expected);
  assert_eq!(alice.expect_msg_type::<SessionEvent>(), expected);
  assert_eq!(bob.expect_msg_type::<SessionEvent>(), expected);

  alice.send(&room, "unknown-room-message");
  alice.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
}
