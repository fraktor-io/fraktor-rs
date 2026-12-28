// SPDX-License-Identifier: Apache-2.0

//! Behaviour of `EdgeClientBridge` that `specs/interface/edge_session_contract.qnt` leaves out.

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeClientBridge, EdgeGatewayProxy,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

use crate::{
  test_link::{exchange, TestLink},
  test_time::{TestClock, TestTimer},
};

const TARGET: EdgeActorId = EdgeActorId::new(1);

fn message(byte: u8) -> EdgeMessage {
  EdgeMessage::new(TARGET, vec![byte])
}

/// Returns a bridge whose handshake is on the first link of the returned pair.
fn handshaking(profile: EdgeProfile) -> (EdgeClientBridge, TestLink, TestLink) {
  let (mut link, gateway_link) = TestLink::pair();
  let mut client = EdgeClientBridge::new(profile, EdgeOfflinePolicy::DropNewest);
  client.connect(&TestClock::default(), &mut TestTimer::default()).expect("connect");
  client.on_link_opened(&mut link).expect("send the handshake");
  (client, link, gateway_link)
}

fn active(profile: EdgeProfile) -> (EdgeClientBridge, TestLink, EdgeGatewayProxy, TestLink) {
  let (mut client, mut link, mut gateway_link) = handshaking(profile);
  let mut gateway = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  exchange(&mut client, &mut link, &mut gateway, &mut gateway_link).expect("handshake");
  assert_eq!((client.state(), gateway.state()), (EdgeSessionState::Active, EdgeSessionState::Active));
  (client, link, gateway, gateway_link)
}

#[test]
fn the_handshake_offers_the_capacity_and_the_free_receive_window() {
  let (client, link, _) = handshaking(EdgeProfile::constrained());
  let frame = link.take_sent().expect("a handshake frame");
  assert_eq!((frame.seq(), frame.kind(), frame.payload()), (1, EdgeFrameKind::Handshake, &[0, 8, 0, 8][..]));
  assert_eq!(client.profile(), EdgeProfile::constrained());
}

#[test]
fn a_session_uses_the_smaller_capacity_of_both_ends() {
  let (mut client, mut link, mut gateway, mut gateway_link) = active(EdgeProfile::standard());
  assert_eq!((client.credits().available(), client.credits().capacity()), (8, 8));
  assert_eq!((client.inbound_window().available(), gateway.credits().available()), (8, 8));

  assert_eq!(client.grant_credits(64, &mut link), Ok(0), "the gateway already holds every credit");
  assert_eq!(gateway.tell(&message(1), &mut gateway_link), Ok(EdgeTellOutcome::Sent));
  client.poll_link(&mut link).expect("receive");
  assert_eq!(client.grant_credits(64, &mut link), Ok(0), "the received message still waits to be drained");
  assert_eq!(client.drain_received(), [message(1)]);
  assert_eq!(client.grant_credits(64, &mut link), Ok(1));
}

#[test]
fn a_message_must_fit_a_frame_with_its_target_in_every_state() {
  let limit = usize::from(EdgeProfile::constrained().max_frame_bytes());
  let largest = EdgeMessage::new(TARGET, vec![0; limit - 4]);
  let oversized = EdgeMessage::new(TARGET, vec![0; limit - 3]);

  let (mut client, mut link, _) = handshaking(EdgeProfile::constrained());
  assert_eq!(client.tell(&oversized, &mut link), Err(EdgeLinkError::FrameTooLarge));
  assert_eq!(client.tell(&largest, &mut link), Ok(EdgeTellOutcome::Queued));

  let (mut client, mut link, mut gateway, mut gateway_link) = active(EdgeProfile::constrained());
  assert_eq!(client.tell(&oversized, &mut link), Err(EdgeLinkError::FrameTooLarge));
  assert_eq!(client.tell(&largest, &mut link), Ok(EdgeTellOutcome::Sent));
  gateway.poll_link(&mut gateway_link).expect("receive");
  assert_eq!(gateway.drain_delivered(), [largest]);
  assert_eq!(client.send_ping(vec![0; limit + 1], &mut link), Err(EdgeLinkError::FrameTooLarge));
  assert_eq!(client.credits().available(), 7, "a refused message costs no credit");
}

#[test]
fn a_full_offline_queue_reports_the_message_it_loses() {
  let (mut link, _) = TestLink::pair();
  for (policy, lost, first) in [
    (EdgeOfflinePolicy::DropNewest, EdgeTellOutcome::Dropped, message(0)),
    (EdgeOfflinePolicy::DropOldest, EdgeTellOutcome::QueuedAfterEviction(message(0)), message(1)),
  ] {
    let mut client = EdgeClientBridge::new(EdgeProfile::constrained(), policy);
    for number in 0..8 {
      assert_eq!(client.tell(&message(number), &mut link), Ok(EdgeTellOutcome::Queued));
    }
    assert_eq!(client.tell(&message(8), &mut link), Ok(lost));
    let queued = client.drain_queued();
    assert_eq!((queued.len(), &queued[0]), (8, &first));
    assert_eq!(client.queued_messages(), 0);
  }
}

#[test]
fn a_link_failure_while_flushing_keeps_the_queue_in_order() {
  let (mut client, mut link, mut gateway_link) = handshaking(EdgeProfile::constrained());
  let mut gateway = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  for number in 0..3 {
    assert_eq!(client.tell(&message(number), &mut link), Ok(EdgeTellOutcome::Queued));
  }
  gateway.poll_link(&mut gateway_link).expect("accept");

  link.send_failure = Some(EdgeLinkError::IoFailure);
  assert_eq!(client.poll_link(&mut link), Err(EdgeLinkError::IoFailure));
  assert_eq!((client.state(), client.queued_messages()), (EdgeSessionState::Active, 3));
  assert_eq!(client.tell(&message(3), &mut link), Err(EdgeLinkError::IoFailure));
  assert_eq!(client.credits().available(), 8, "a failed send costs no credit");

  link.send_failure = None;
  assert_eq!(client.tell(&message(3), &mut link), Ok(EdgeTellOutcome::Sent));
  gateway.poll_link(&mut gateway_link).expect("receive");
  assert_eq!(gateway.drain_delivered(), [message(0), message(1), message(2), message(3)]);
}

#[test]
fn a_full_send_queue_refuses_messages_and_delays_the_offline_queue() {
  let (mut client, mut link, mut gateway, mut gateway_link) = active(EdgeProfile::constrained());
  for _ in 0..8 {
    client.send_ping(Vec::new(), &mut link).expect("fill the send queue");
  }
  assert_eq!(client.tell(&message(0), &mut link), Err(EdgeLinkError::Backpressure));
  assert_eq!(client.send_ping(Vec::new(), &mut link), Err(EdgeLinkError::Backpressure));

  let ping = EdgeFrame::new(100, EdgeFrameKind::Ping, Vec::new());
  assert_eq!(client.on_inbound(&ping, &mut link), Err(EdgeLinkError::Backpressure));

  exchange(&mut client, &mut link, &mut gateway, &mut gateway_link).expect("empty the send queue");
  assert_eq!(client.pong_count(), 8);
  assert_eq!(client.on_inbound(&ping, &mut link), Ok(()), "a frame that failed may be handled again");
}

#[test]
fn a_link_that_does_not_accept_the_handshake_leaves_the_attempt_to_its_deadline() {
  let (mut link, _gateway_link) = TestLink::pair();
  let (mut clock, mut timer) = (TestClock(5), TestTimer::default());
  let mut client = EdgeClientBridge::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  assert_eq!(client.on_link_opened(&mut link), Err(EdgeLinkError::Closed));

  client.connect(&clock, &mut timer).expect("connect");
  link.send_failure = Some(EdgeLinkError::IoFailure);
  assert_eq!(client.on_link_opened(&mut link), Err(EdgeLinkError::IoFailure));
  assert_eq!((client.state(), timer.0), (EdgeSessionState::Connecting, 10_005));

  clock.0 = 10_005;
  assert_eq!(client.on_deadline(&clock, &mut timer, &mut link), Ok(EdgeSessionState::Reconnecting));
  assert_eq!((link.closed, timer.0), (true, 10_505));
}

#[test]
fn malformed_and_unexpected_frames_change_nothing() {
  let (mut client, mut link, _gateway_link) = handshaking(EdgeProfile::constrained());
  for (kind, payload, error) in [
    (EdgeFrameKind::HandshakeAck, vec![0, 8], EdgeLinkError::MalformedFrame),
    (EdgeFrameKind::Handshake, vec![0, 8, 0, 8], EdgeLinkError::MalformedFrame),
    (EdgeFrameKind::Data, vec![0; 4], EdgeLinkError::Closed),
    (EdgeFrameKind::Pong, Vec::new(), EdgeLinkError::Closed),
    (EdgeFrameKind::HandshakeAck, vec![0; 2049], EdgeLinkError::FrameTooLarge),
  ] {
    assert_eq!(client.on_inbound(&EdgeFrame::new(1, kind, payload), &mut link), Err(error), "{kind:?}");
  }
  assert_eq!(client.state(), EdgeSessionState::Handshaking);
  assert_eq!(client.send_ping(Vec::new(), &mut link), Err(EdgeLinkError::Closed));
  assert_eq!(client.grant_credits(1, &mut link), Err(EdgeLinkError::Closed));

  let ack = EdgeFrame::new(1, EdgeFrameKind::HandshakeAck, vec![0, 8, 0, 8]);
  assert_eq!(client.on_inbound(&ack, &mut link), Ok(()));
  for (kind, payload) in [
    (EdgeFrameKind::Data, vec![0; 3]),
    (EdgeFrameKind::CreditGrant, vec![1]),
    (EdgeFrameKind::HandshakeReject, Vec::new()),
  ] {
    let frame = EdgeFrame::new(2, kind, payload);
    assert_eq!(client.on_inbound(&frame, &mut link), Err(EdgeLinkError::MalformedFrame), "{kind:?}");
  }
  assert_eq!(client.state(), EdgeSessionState::Active);
  assert_eq!(client.on_inbound(&ack, &mut link), Err(EdgeLinkError::DuplicateFrame));
}

#[test]
fn polling_skips_duplicates_and_handles_the_frames_after_them() {
  let (mut client, mut link, _gateway, mut gateway_link) = active(EdgeProfile::constrained());
  let data = |seq| EdgeFrame::new(seq, EdgeFrameKind::Data, vec![0, 0, 0, 1, 9]);
  for seq in [10, 10, 9, 11] {
    gateway_link.send_frame(&data(seq)).expect("send");
  }
  assert_eq!(client.poll_link(&mut link), Ok(2));
  assert_eq!(client.drain_received(), [message(9), message(9)]);
}

#[test]
fn a_gateway_that_restarts_its_numbering_is_accepted_after_a_rejection() {
  let (mut client, mut link, _) = handshaking(EdgeProfile::constrained());
  let reject = EdgeFrame::new(50, EdgeFrameKind::HandshakeReject, Vec::new());
  client.on_inbound(&reject, &mut link).expect("reject");
  assert_eq!(client.state(), EdgeSessionState::Disconnected);

  client.connect(&TestClock::default(), &mut TestTimer::default()).expect("connect again");
  client.on_link_opened(&mut link).expect("send the handshake");
  let ack = EdgeFrame::new(1, EdgeFrameKind::HandshakeAck, vec![0, 8, 0, 8]);
  assert_eq!(client.on_inbound(&ack, &mut link), Ok(()));
  assert_eq!(client.state(), EdgeSessionState::Active);
}

#[test]
fn undrained_messages_never_exceed_the_capacity_of_the_receiver() {
  let profile = EdgeProfile::standard();
  let (mut client, mut link, mut gateway, mut gateway_link) = active(profile);
  let (mut clock, mut timer) = (TestClock::default(), TestTimer::default());
  let mut received = 0;
  for _ in 0..=profile.initial_credits() / gateway.credits().capacity() {
    let window = client.inbound_window().available();
    assert!(received + window <= profile.initial_credits(), "{received} waiting, {window} granted");
    assert_eq!(gateway.credits().available(), window, "both ends count the same credits");
    for _ in 0..window {
      assert_eq!(gateway.tell(&message(0), &mut gateway_link), Ok(EdgeTellOutcome::Sent));
      client.poll_link(&mut link).expect("receive");
    }
    received += window;

    client.on_link_closed(&clock, &mut timer).expect("close");
    gateway.on_peer_disconnected().expect("close");
    (link, gateway_link) = TestLink::pair();
    clock.0 = timer.0;
    client.on_deadline(&clock, &mut timer, &mut link).expect("reconnect");
    client.on_link_opened(&mut link).expect("send the handshake");
    exchange(&mut client, &mut link, &mut gateway, &mut gateway_link).expect("handshake");
  }
  assert_eq!((received, client.inbound_window().available()), (profile.initial_credits(), 0));
  assert_eq!(client.drain_received().len(), usize::from(profile.initial_credits()));
}

#[test]
fn polling_with_a_full_send_queue_loses_a_ping_but_no_message() {
  let (mut client, mut link, mut gateway, mut gateway_link) = active(EdgeProfile::constrained());
  for number in 0..8 {
    assert_eq!(gateway.tell(&message(number), &mut gateway_link), Ok(EdgeTellOutcome::Sent));
  }
  client.send_ping(vec![1], &mut link).expect("ping");
  assert_eq!(client.tell(&message(9), &mut link), Ok(EdgeTellOutcome::Sent));

  assert_eq!(gateway.poll_link(&mut gateway_link), Err(EdgeLinkError::Backpressure));
  assert_eq!(gateway.poll_link(&mut gateway_link), Ok(1), "a full send queue must not stop the receiving side");
  assert_eq!(gateway.drain_delivered(), [message(9)]);

  client.poll_link(&mut link).expect("receive");
  assert_eq!((client.pong_count(), client.drain_received().len()), (0, 8));
  client.send_ping(vec![2], &mut link).expect("ping again");
  exchange(&mut client, &mut link, &mut gateway, &mut gateway_link).expect("answer");
  assert_eq!(client.pong_count(), 1);
}

#[test]
fn one_frame_links_deliver_offline_queues_in_both_directions_without_stalling() {
  let (mut client_link, mut gateway_link) = TestLink::pair();
  client_link.send_capacity = Some(1);
  gateway_link.send_capacity = Some(1);

  let (clock, mut timer) = (TestClock::default(), TestTimer::default());
  let mut client = EdgeClientBridge::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  let mut gateway = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);

  for number in 0..3 {
    assert_eq!(client.tell(&message(number), &mut client_link), Ok(EdgeTellOutcome::Queued));
    assert_eq!(gateway.tell(&message(10 + number), &mut gateway_link), Ok(EdgeTellOutcome::Queued));
  }

  client.connect(&clock, &mut timer).expect("connect");
  client.on_link_opened(&mut client_link).expect("send handshake");

  exchange(&mut client, &mut client_link, &mut gateway, &mut gateway_link).expect("exchange without stalling");

  assert_eq!((client.state(), gateway.state()), (EdgeSessionState::Active, EdgeSessionState::Active));
  assert_eq!((client.queued_messages(), gateway.queued_messages()), (0, 0));
  assert_eq!(gateway.drain_delivered(), [message(0), message(1), message(2)]);
  assert_eq!(client.drain_received(), [message(10), message(11), message(12)]);
}
