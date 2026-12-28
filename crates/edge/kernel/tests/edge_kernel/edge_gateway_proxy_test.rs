// SPDX-License-Identifier: Apache-2.0

//! Behaviour of `EdgeGatewayProxy` that `specs/interface/edge_gateway_proxy_contract.qnt` leaves out.

use fraktor_edge_kernel::{
  message::{EdgeActorId, EdgeMessage, EdgeTellOutcome},
  EdgeGatewayProxy,
};
use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeProfile};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

use crate::test_link::TestLink;

fn message(byte: u8) -> EdgeMessage {
  EdgeMessage::new(EdgeActorId::new(1), vec![byte])
}

fn data(seq: u32, byte: u8) -> EdgeFrame {
  EdgeFrame::new(seq, EdgeFrameKind::Data, vec![0, 0, 0, 1, byte])
}

fn handshake(seq: u32, capacity: u8, window: u8) -> EdgeFrame {
  EdgeFrame::new(seq, EdgeFrameKind::Handshake, vec![0, capacity, 0, window])
}

/// Returns a proxy that has accepted `request`, and the link on which it has answered.
fn attached(request: &EdgeFrame) -> (EdgeGatewayProxy, TestLink) {
  let (mut link, _) = TestLink::pair();
  let mut proxy = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  proxy.on_inbound(request, &mut link).expect("accept");
  assert_eq!(proxy.state(), EdgeSessionState::Active);
  let ack = link.take_sent().expect("an acknowledgement");
  assert_eq!((ack.kind(), ack.payload()), (EdgeFrameKind::HandshakeAck, &[0, 8, 0, 8][..]));
  (proxy, link)
}

#[test]
fn a_device_that_offers_less_receives_less() {
  let (mut proxy, mut link) = attached(&handshake(1, 4, 2));
  assert_eq!((proxy.credits().available(), proxy.inbound_window().available()), (2, 4));
  for number in 0..2 {
    assert_eq!(proxy.tell(&message(number), &mut link), Ok(EdgeTellOutcome::Sent));
  }
  assert_eq!(proxy.tell(&message(2), &mut link), Ok(EdgeTellOutcome::Queued));
}

#[test]
fn a_device_that_offers_no_window_leaves_the_queue_waiting_for_credit() {
  let (mut link, _) = TestLink::pair();
  let mut proxy = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  for number in 0..2 {
    assert_eq!(proxy.tell(&message(number), &mut link), Ok(EdgeTellOutcome::Queued));
  }
  proxy.on_inbound(&handshake(1, 8, 0), &mut link).expect("accept");
  assert_eq!(proxy.queued_messages(), 2);
  assert_eq!(proxy.tell(&message(2), &mut link), Ok(EdgeTellOutcome::Queued), "it must not overtake");

  proxy.on_inbound(&EdgeFrame::new(2, EdgeFrameKind::CreditGrant, vec![0, 4]), &mut link).expect("grant");
  assert_eq!((proxy.queued_messages(), proxy.credits().available()), (0, 1));
  link.take_sent().expect("an acknowledgement");
  for number in 0..3 {
    let frame = link.take_sent().expect("a message");
    assert_eq!((frame.kind(), frame.payload()), (EdgeFrameKind::Data, &[0, 0, 0, 1, number][..]));
  }
}

#[test]
fn a_message_waits_while_the_send_queue_of_the_link_is_full() {
  let (mut proxy, mut link) = attached(&handshake(1, 8, 8));
  link.send_capacity = Some(1);
  assert_eq!(proxy.tell(&message(0), &mut link), Ok(EdgeTellOutcome::Sent));
  assert_eq!(proxy.tell(&message(1), &mut link), Ok(EdgeTellOutcome::Queued));
  assert_eq!((proxy.queued_messages(), proxy.credits().available()), (1, 7), "a waiting message costs no credit");

  link.take_sent().expect("the first message");
  assert_eq!(proxy.poll_link(&mut link), Ok(0));
  let frame = link.take_sent().expect("the waiting message");
  assert_eq!((frame.kind(), frame.payload()), (EdgeFrameKind::Data, &[0, 0, 0, 1, 1][..]));
  assert_eq!((proxy.queued_messages(), proxy.credits().available()), (0, 6));
}

#[test]
fn undrained_messages_shrink_the_window_of_the_next_session() {
  let (mut proxy, mut link) = attached(&handshake(1, 8, 8));
  for seq in 2..10 {
    proxy.on_inbound(&data(seq, 0), &mut link).expect("within the window");
  }
  assert_eq!(proxy.on_inbound(&data(10, 0), &mut link), Err(EdgeLinkError::Backpressure));
  assert_eq!(proxy.grant_credits(8, &mut link), Ok(0));

  proxy.on_peer_disconnected().expect("disconnect");
  proxy.on_inbound(&handshake(1, 8, 8), &mut link).expect("accept again");
  let ack = link.take_sent().expect("an acknowledgement");
  assert_eq!(ack.payload(), [0, 8, 0, 0]);
  assert_eq!(proxy.on_inbound(&data(2, 0), &mut link), Err(EdgeLinkError::Backpressure));

  assert_eq!(proxy.drain_delivered().len(), 8);
  assert_eq!(proxy.grant_credits(8, &mut link), Ok(8));
  assert_eq!(proxy.on_inbound(&data(2, 0), &mut link), Ok(()));
}

#[test]
fn only_the_accepted_handshake_is_acknowledged_again() {
  let request = handshake(1, 8, 8);
  let (mut proxy, mut link) = attached(&request);
  assert_eq!(proxy.on_inbound(&request, &mut link), Ok(()));
  assert_eq!(link.take_sent().map(|ack| ack.payload().to_vec()), Some(vec![0, 8, 0, 8]));
  for other in [handshake(2, 8, 8), handshake(1, 4, 4)] {
    assert_eq!(proxy.on_inbound(&other, &mut link), Err(EdgeLinkError::MalformedFrame));
  }
}

#[test]
fn malformed_and_unexpected_frames_change_nothing() {
  let (mut link, _) = TestLink::pair();
  let mut proxy = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  for (kind, payload, error) in [
    (EdgeFrameKind::Handshake, vec![0, 8], EdgeLinkError::MalformedFrame),
    (EdgeFrameKind::Handshake, vec![0; 2049], EdgeLinkError::FrameTooLarge),
    (EdgeFrameKind::Data, vec![0; 4], EdgeLinkError::Closed),
    (EdgeFrameKind::Ping, Vec::new(), EdgeLinkError::Closed),
    (EdgeFrameKind::Pong, Vec::new(), EdgeLinkError::MalformedFrame),
    (EdgeFrameKind::HandshakeAck, vec![0; 4], EdgeLinkError::MalformedFrame),
    (EdgeFrameKind::HandshakeReject, Vec::new(), EdgeLinkError::MalformedFrame),
  ] {
    assert_eq!(proxy.on_inbound(&EdgeFrame::new(1, kind, payload), &mut link), Err(error), "{kind:?}");
  }
  assert_eq!(proxy.state(), EdgeSessionState::Disconnected);
  assert_eq!(proxy.grant_credits(1, &mut link), Err(EdgeLinkError::Closed));
  assert_eq!(link.queued_outbound_frames(), 0);

  let (mut proxy, mut link) = attached(&handshake(1, 8, 8));
  for (kind, payload) in [(EdgeFrameKind::Data, vec![0; 3]), (EdgeFrameKind::CreditGrant, vec![0; 3])] {
    let frame = EdgeFrame::new(2, kind, payload);
    assert_eq!(proxy.on_inbound(&frame, &mut link), Err(EdgeLinkError::MalformedFrame), "{kind:?}");
  }
  assert_eq!(proxy.inbound_window().available(), 8);
  assert_eq!(proxy.on_inbound(&data(1, 0), &mut link), Err(EdgeLinkError::DuplicateFrame));
  assert_eq!(proxy.reject_handshake(&mut link), Err(EdgeLinkError::MalformedFrame));
}

#[test]
fn oversized_unexpected_frames_are_rejected_as_too_large() {
  let oversized = vec![0; usize::from(EdgeProfile::constrained().max_frame_bytes()) + 1];
  let (mut link, _) = TestLink::pair();
  let mut disconnected = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  for kind in [EdgeFrameKind::HandshakeAck, EdgeFrameKind::HandshakeReject, EdgeFrameKind::Pong] {
    assert_eq!(
      disconnected.on_inbound(&EdgeFrame::new(1, kind, oversized.clone()), &mut link),
      Err(EdgeLinkError::FrameTooLarge),
      "disconnected {kind:?}"
    );
    assert_eq!(
      disconnected.on_inbound(&EdgeFrame::new(1, kind, Vec::new()), &mut link),
      Err(EdgeLinkError::MalformedFrame),
      "disconnected valid-size {kind:?}"
    );
  }

  let (mut active, mut active_link) = attached(&handshake(1, 8, 8));
  for kind in [EdgeFrameKind::HandshakeAck, EdgeFrameKind::HandshakeReject, EdgeFrameKind::Pong] {
    assert_eq!(
      active.on_inbound(&EdgeFrame::new(2, kind, oversized.clone()), &mut active_link),
      Err(EdgeLinkError::FrameTooLarge),
      "active {kind:?}"
    );
    assert_eq!(
      active.on_inbound(&EdgeFrame::new(2, kind, Vec::new()), &mut active_link),
      Err(EdgeLinkError::MalformedFrame),
      "active valid-size {kind:?}"
    );
  }
}

#[test]
fn a_link_failure_leaves_the_session_as_it_was() {
  let (mut link, _) = TestLink::pair();
  link.send_failure = Some(EdgeLinkError::IoFailure);
  let mut proxy = EdgeGatewayProxy::new(EdgeProfile::constrained(), EdgeOfflinePolicy::DropNewest);
  assert_eq!(proxy.on_inbound(&handshake(1, 8, 8), &mut link), Err(EdgeLinkError::IoFailure));
  assert_eq!(proxy.reject_handshake(&mut link), Err(EdgeLinkError::IoFailure));
  assert_eq!(proxy.state(), EdgeSessionState::Disconnected);

  let (mut proxy, mut link) = attached(&handshake(1, 8, 8));
  proxy.on_inbound(&data(2, 5), &mut link).expect("receive");
  assert_eq!(proxy.drain_delivered(), [message(5)]);
  link.send_failure = Some(EdgeLinkError::IoFailure);
  assert_eq!(proxy.grant_credits(1, &mut link), Err(EdgeLinkError::IoFailure));
  assert_eq!(proxy.inbound_window().available(), 7, "a grant that was not sent does not count");
  assert_eq!(proxy.tell(&message(0), &mut link), Err(EdgeLinkError::IoFailure));
  assert_eq!(proxy.credits().available(), 8);
}
