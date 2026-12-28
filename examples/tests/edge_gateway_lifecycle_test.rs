// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the hub and devices of the `edge_gateway_lifecycle` example.

use std::{fs, io, path::Path};

use fraktor_edge_kernel::message::{EdgeActorId, EdgeMessage, EdgeTellOutcome};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_examples::edge_gateway_lifecycle::{EdgeDevice, EdgeHub, VirtualClock};

const SENSOR: EdgeActorId = EdgeActorId::new(1);
const DISPLAY: EdgeActorId = EdgeActorId::new(2);
const PROFILE: EdgeProfile = EdgeProfile::constrained();

fn message(target: EdgeActorId, number: u8) -> EdgeMessage {
  EdgeMessage::new(target, vec![number])
}

fn numbers(messages: &[EdgeMessage]) -> Vec<u8> {
  messages.iter().flat_map(|message| message.payload().to_vec()).collect()
}

/// Hub with a connected sensor and a connected display. `policy` is the one of the hub.
fn connected(policy: EdgeOfflinePolicy, clock: &VirtualClock) -> (EdgeHub, EdgeDevice, EdgeDevice) {
  let mut hub = EdgeHub::default();
  let mut connect = |id| {
    let mut device = EdgeDevice::new(PROFILE, EdgeOfflinePolicy::DropNewest);
    hub.register(id, PROFILE, policy);
    hub.accept(id, device.connect(clock).expect("a new device can connect")).expect("the device is registered");
    assert!(device.poll(clock).expect("the hub answers the handshake").is_empty());
    assert_eq!(device.state(), EdgeSessionState::Active);
    assert_eq!(hub.state(id), Some(EdgeSessionState::Active));
    device
  };
  let (sensor, display) = (connect(SENSOR), connect(DISPLAY));
  (hub, sensor, display)
}

#[test]
fn the_hub_forwards_messages_in_both_directions() {
  let clock = VirtualClock::default();
  let (mut hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);

  assert_eq!(sensor.tell(&message(DISPLAY, 1)), Ok(EdgeTellOutcome::Sent));
  assert_eq!(display.tell(&message(SENSOR, 2)), Ok(EdgeTellOutcome::Sent));
  let forwarded = hub.forward();

  assert_eq!(forwarded, [(DISPLAY, EdgeTellOutcome::Sent), (SENSOR, EdgeTellOutcome::Sent)]);
  assert_eq!(numbers(&display.poll(&clock).expect("the display is connected")), [1]);
  assert_eq!(numbers(&sensor.poll(&clock).expect("the sensor is connected")), [2]);
  assert_eq!(hub.stop(), []);
}

#[test]
fn messages_wait_on_both_ends_and_arrive_in_order_after_the_reconnect_delay() {
  let mut clock = VirtualClock::default();
  let (mut hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  display.lose_link(&clock).expect("the display is connected");
  for number in [1, 2, 3] {
    assert_eq!(sensor.tell(&message(DISPLAY, number)), Ok(EdgeTellOutcome::Sent));
    assert_eq!(display.tell(&message(SENSOR, number + 10)), Ok(EdgeTellOutcome::Queued));
  }
  hub.forward();
  assert_eq!(hub.state(DISPLAY), Some(EdgeSessionState::Reconnecting));
  assert_eq!((hub.queued_messages(DISPLAY), display.queued_messages()), (3, 3));

  clock.set(display.deadline_millis() - 1);
  assert!(display.reconnect(&clock).expect("an early call is allowed").is_none(), "dialed before the delay");
  clock.set(display.deadline_millis());
  let link = display.reconnect(&clock).expect("the delay has passed").expect("the display dials");
  hub.accept(DISPLAY, link).expect("the display is registered");

  assert_eq!(numbers(&display.poll(&clock).expect("the display is connected")), [1, 2, 3]);
  hub.forward();
  assert_eq!(numbers(&sensor.poll(&clock).expect("the sensor is connected")), [11, 12, 13]);
  assert_eq!((hub.queued_messages(DISPLAY), display.queued_messages()), (0, 0));
  assert_eq!(hub.stop(), []);
}

#[test]
fn a_full_queue_loses_the_message_that_the_policy_selects() {
  let last = u8::try_from(PROFILE.max_offline_queue()).expect("the queue is small");
  for (policy, lost) in [(EdgeOfflinePolicy::DropNewest, last), (EdgeOfflinePolicy::DropOldest, 0)] {
    let clock = VirtualClock::default();
    let (mut hub, mut sensor, mut display) = connected(policy, &clock);
    display.lose_link(&clock).expect("the display is connected");
    for number in 0..=last {
      assert_eq!(sensor.tell(&message(DISPLAY, number)), Ok(EdgeTellOutcome::Sent), "{policy:?}");
      hub.forward();
      sensor.poll(&clock).expect("the hub gives the sensor credit again");
    }

    assert_eq!(hub.queued_messages(DISPLAY), usize::from(last), "{policy:?}");
    assert_eq!(numbers(&hub.stop())[0], lost, "{policy:?}");
  }
}

#[test]
fn stopping_the_hub_returns_undelivered_messages_and_ends_the_connections() {
  let clock = VirtualClock::default();
  let (mut hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  assert_eq!(sensor.tell(&message(EdgeActorId::new(99), 1)), Ok(EdgeTellOutcome::Sent));
  assert_eq!(hub.forward(), []);
  display.lose_link(&clock).expect("the display is connected");
  assert_eq!(sensor.tell(&message(DISPLAY, 2)), Ok(EdgeTellOutcome::Sent));
  assert_eq!(hub.forward(), [(DISPLAY, EdgeTellOutcome::Queued)]);

  assert_eq!(numbers(&hub.stop()), [1, 2]);

  sensor.poll(&clock).expect("the end of the connection is no error");
  assert_eq!(sensor.state(), EdgeSessionState::Reconnecting);
}

#[test]
fn an_unregistered_device_is_refused() {
  let clock = VirtualClock::default();
  let mut device = EdgeDevice::new(PROFILE, EdgeOfflinePolicy::DropNewest);
  let link = device.connect(&clock).expect("a new device can connect");

  let refused = EdgeHub::default().accept(SENSOR, link).expect_err("the device is not registered");

  assert_eq!(refused.kind(), io::ErrorKind::NotFound);
  device.poll(&clock).expect("the end of the connection is no error");
  assert_eq!(device.state(), EdgeSessionState::Reconnecting);
}

#[test]
fn received_messages_survive_a_full_send_queue() {
  let clock = VirtualClock::default();
  let (mut hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  assert_eq!(display.tell(&message(SENSOR, 1)), Ok(EdgeTellOutcome::Sent));
  hub.forward();
  for number in 0..u8::try_from(PROFILE.max_outbound_queue()).expect("the queue is small") {
    assert_eq!(sensor.tell(&message(DISPLAY, number)), Ok(EdgeTellOutcome::Sent));
  }

  assert_eq!(numbers(&sensor.poll(&clock).expect("a credit grant that does not fit is no error")), [1]);

  hub.forward();
  sensor.poll(&clock).expect("the send queue has room again");
  for number in 0..u8::try_from(PROFILE.initial_credits()).expect("the window is small") {
    assert_eq!(display.tell(&message(SENSOR, number)), Ok(EdgeTellOutcome::Sent));
    let forwarded = hub.forward();
    assert_eq!(forwarded, [(SENSOR, EdgeTellOutcome::Sent)], "the sensor made up for the credit");
    display.poll(&clock).expect("the hub gives the display credit again");
  }
}

#[test]
fn frames_that_arrived_before_the_link_was_lost_are_delivered() {
  let mut clock = VirtualClock::default();
  let (mut hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  for number in [1, 2] {
    assert_eq!(sensor.tell(&message(DISPLAY, number)), Ok(EdgeTellOutcome::Sent));
  }
  hub.forward();

  display.lose_link(&clock).expect("the display is connected");
  assert_eq!(display.state(), EdgeSessionState::Reconnecting);
  clock.set(display.deadline_millis());
  let link = display.reconnect(&clock).expect("the delay has passed").expect("the display dials");
  hub.accept(DISPLAY, link).expect("the display is registered");

  assert_eq!(numbers(&display.poll(&clock).expect("the display is connected")), [1, 2]);
}

#[test]
fn polling_during_the_reconnect_delay_reports_nothing_and_keeps_the_deadline() {
  let mut clock = VirtualClock::default();
  let (hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  display.lose_link(&clock).expect("the display is connected");
  assert_eq!(hub.stop(), []);

  for now in [0, 100, 200] {
    clock.set(now);
    for device in [&mut sensor, &mut display] {
      assert_eq!(device.poll(&clock).expect("a closed link is reported once"), []);
      assert_eq!(device.state(), EdgeSessionState::Reconnecting);
      assert_eq!(device.deadline_millis(), 500);
    }
  }
}

#[test]
fn an_answered_handshake_is_not_given_up_at_the_connect_timeout() {
  let mut clock = VirtualClock::default();
  let (mut hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  display.lose_link(&clock).expect("the display is connected");
  assert_eq!(sensor.tell(&message(DISPLAY, 1)), Ok(EdgeTellOutcome::Sent));
  hub.forward();
  clock.set(display.deadline_millis());
  let link = display.reconnect(&clock).expect("the delay has passed").expect("the display dials");
  hub.accept(DISPLAY, link).expect("the display is registered");

  clock.set(display.deadline_millis());
  assert!(display.reconnect(&clock).expect("the answer has arrived").is_none(), "dialed again");

  assert_eq!(display.state(), EdgeSessionState::Active);
  assert_eq!(numbers(&display.poll(&clock).expect("the display is connected")), [1]);
}

#[test]
fn stopping_the_hub_reports_messages_that_it_has_not_forwarded() {
  let clock = VirtualClock::default();
  let (mut hub, mut sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  display.lose_link(&clock).expect("the display is connected");
  assert_eq!(sensor.tell(&message(DISPLAY, 1)), Ok(EdgeTellOutcome::Sent));
  hub.forward();
  for number in [2, 3] {
    assert_eq!(sensor.tell(&message(DISPLAY, number)), Ok(EdgeTellOutcome::Sent));
  }

  let mut undelivered = numbers(&hub.stop());

  undelivered.sort_unstable();
  assert_eq!(undelivered, [1, 2, 3]);
}

#[test]
fn a_message_too_large_for_its_target_costs_only_itself() {
  let clock = VirtualClock::default();
  let (mut hub, _sensor, mut display) = connected(EdgeOfflinePolicy::DropNewest, &clock);
  let camera_id = EdgeActorId::new(3);
  let mut camera = EdgeDevice::new(EdgeProfile::standard(), EdgeOfflinePolicy::DropNewest);
  hub.register(camera_id, EdgeProfile::standard(), EdgeOfflinePolicy::DropNewest);
  hub.accept(camera_id, camera.connect(&clock).expect("a new device can connect")).expect("the camera is registered");
  camera.poll(&clock).expect("the hub answers the handshake");
  let oversized = EdgeMessage::new(DISPLAY, vec![0; usize::from(PROFILE.max_frame_bytes())]);
  for told in [&message(DISPLAY, 1), &oversized, &message(DISPLAY, 2), &message(SENSOR, 3)] {
    assert_eq!(camera.tell(told), Ok(EdgeTellOutcome::Sent));
  }

  let forwarded = hub.forward();

  let sent = |target| (target, EdgeTellOutcome::Sent);
  assert_eq!(forwarded, [sent(DISPLAY), sent(DISPLAY), sent(SENSOR)]);
  assert_eq!(numbers(&display.poll(&clock).expect("the display is connected")), [1, 2]);
  assert_eq!(hub.stop(), [oversized]);
}

#[test]
fn both_readme_files_register_the_example() {
  for readme in ["README.md", "README.ja.md"] {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(readme);
    let text = fs::read_to_string(&path).unwrap_or_else(|err| panic!("failed to read {readme}: {err}"));
    assert!(text.contains("cargo run -p fraktor-examples --example edge_gateway_lifecycle\n"), "{readme}: run command");
    let rows = text.lines().filter(|line| line.starts_with("| 83 | `edge_gateway_lifecycle` |")).count();
    assert_eq!(rows, 1, "{readme}: index row");
  }
}
