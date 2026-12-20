// SPDX-License-Identifier: Apache-2.0

//! Integration test wiring `EdgeClientBridge` and `EdgeGatewayProxy` over an in-memory link.

use std::collections::VecDeque;

use fraktor_edge_domain::{session::EdgeSessionState, EdgeProfile};
use fraktor_edge_kernel::{EdgeClientBridge, EdgeGatewayProxy};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

#[derive(Default)]
struct InMemoryLink {
  outbound: VecDeque<EdgeFrame>,
  closed: bool,
}

impl InMemoryLink {
  fn pop(&mut self) -> Option<EdgeFrame> {
    self.outbound.pop_front()
  }
}

impl EdgeLinkPort for InMemoryLink {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    if self.closed {
      return Err(EdgeLinkError::Closed);
    }
    self.outbound.push_back(frame.clone());
    Ok(())
  }

  fn close(&mut self) {
    self.closed = true;
  }

  fn queued_outbound_frames(&self) -> usize {
    self.outbound.len()
  }
}

fn pump_client_to_gateway(
  client_to_gw: &mut InMemoryLink,
  gw_to_client: &mut InMemoryLink,
  gateway: &mut EdgeGatewayProxy,
) {
  while let Some(frame) = client_to_gw.pop() {
    gateway.on_inbound(&frame, gw_to_client).expect("gateway should accept client frame");
  }
}

fn pump_gateway_to_client(
  gw_to_client: &mut InMemoryLink,
  client_to_gw: &mut InMemoryLink,
  client: &mut EdgeClientBridge,
) {
  while let Some(frame) = gw_to_client.pop() {
    client.on_inbound(&frame, client_to_gw).expect("client should accept gateway frame");
  }
}

#[test]
fn walking_skeleton_handshake_ping_data_backpressure_and_reconnect() {
  let profile = EdgeProfile::constrained();
  let mut client = EdgeClientBridge::new(profile);
  let mut gateway = EdgeGatewayProxy::new(profile);
  let mut c2g = InMemoryLink::default();
  let mut g2c = InMemoryLink::default();

  // 1. Handshake round-trip
  client.connect().expect("connect from disconnected");
  assert_eq!(client.state(), EdgeSessionState::Connecting);
  client.on_link_opened(&mut c2g).expect("emit handshake");
  assert_eq!(client.state(), EdgeSessionState::Handshaking);

  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.state(), EdgeSessionState::Active);
  assert_eq!(gateway.credits_granted(), profile.initial_credits());

  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  assert_eq!(client.state(), EdgeSessionState::Active);
  assert_eq!(client.credits().available(), profile.initial_credits());

  // 2. Ping-Pong liveness round-trip
  client.send_ping(b"hb-1".to_vec(), &mut c2g).expect("send ping");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  assert_eq!(client.pong_count(), 1);

  // 3. Data exchange until credit budget is exhausted (backpressure)
  for idx in 0..profile.initial_credits() {
    client.send_data(vec![idx as u8], &mut c2g).expect("send within credit budget");
  }
  assert_eq!(client.credits().available(), 0);
  assert_eq!(client.send_data(b"overflow".to_vec(), &mut c2g), Err(EdgeLinkError::Backpressure));

  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.delivered().len(), usize::from(profile.initial_credits()));
  assert_eq!(gateway.drain_delivered().len(), usize::from(profile.initial_credits()));

  // 4. Credit replenishment unblocks data sending
  gateway.grant_credits(2, &mut g2c).expect("grant 2 credits");
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  assert_eq!(client.credits().available(), 2);

  client.send_data(b"after-grant".to_vec(), &mut c2g).expect("send after credit grant");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.delivered().last().map(Vec::as_slice), Some(b"after-grant".as_slice()));

  // 5. Disconnect and reconnect cleanly
  c2g.close();
  g2c.close();
  client.on_link_closed().expect("client disconnect");
  gateway.on_peer_disconnected().expect("gateway disconnect");
  assert_eq!(client.state(), EdgeSessionState::Reconnecting);
  assert_eq!(gateway.state(), EdgeSessionState::Reconnecting);
  assert_eq!(client.credits().available(), 0);

  let mut c2g_reconnected = InMemoryLink::default();
  let mut g2c_reconnected = InMemoryLink::default();
  client.on_backoff_elapsed().expect("backoff elapsed");
  client.on_link_opened(&mut c2g_reconnected).expect("re-handshake");
  pump_client_to_gateway(&mut c2g_reconnected, &mut g2c_reconnected, &mut gateway);
  pump_gateway_to_client(&mut g2c_reconnected, &mut c2g_reconnected, &mut client);

  assert_eq!(client.state(), EdgeSessionState::Active);
  assert_eq!(gateway.state(), EdgeSessionState::Active);
  assert_eq!(client.credits().available(), profile.initial_credits());
}

struct FailingLink {
  error: EdgeLinkError,
}

impl EdgeLinkPort for FailingLink {
  fn send_frame(&mut self, _frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    Err(self.error)
  }

  fn close(&mut self) {}
}

#[test]
fn failed_send_data_preserves_credit_budget() {
  let profile = EdgeProfile::constrained();
  let mut client = EdgeClientBridge::new(profile);
  let mut c2g = InMemoryLink::default();

  client.connect().expect("connect");
  client.on_link_opened(&mut c2g).expect("open link");
  let ack = EdgeFrame::new(1, EdgeFrameKind::HandshakeAck, 1u16.to_be_bytes().to_vec());
  client.on_inbound(&ack, &mut c2g).expect("accept handshake");
  assert_eq!(client.credits().available(), 1);

  for err in [EdgeLinkError::IoFailure, EdgeLinkError::Backpressure, EdgeLinkError::Closed] {
    let mut failing = FailingLink { error: err };
    assert_eq!(client.send_data(b"retry".to_vec(), &mut failing), Err(err));
    assert_eq!(client.credits().available(), 1);
  }

  client.send_data(b"retry".to_vec(), &mut c2g).expect("subsequent retry succeeds");
  assert_eq!(client.credits().available(), 0);
}

#[test]
fn malformed_handshake_ack_and_credit_grant_are_rejected_without_granting_credits() {
  let profile = EdgeProfile::constrained();
  let mut client = EdgeClientBridge::new(profile);
  let mut c2g = InMemoryLink::default();

  client.connect().expect("connect");
  client.on_link_opened(&mut c2g).expect("open link");

  for bad_payload in [vec![], vec![0x01], vec![0x00, 0x01, 0x02]] {
    let bad_ack = EdgeFrame::new(1, EdgeFrameKind::HandshakeAck, bad_payload);
    assert_eq!(client.on_inbound(&bad_ack, &mut c2g), Err(EdgeLinkError::MalformedFrame));
    assert_eq!(client.state(), EdgeSessionState::Handshaking);
    assert_eq!(client.credits().available(), 0);
  }

  let valid_ack = EdgeFrame::new(2, EdgeFrameKind::HandshakeAck, 0u16.to_be_bytes().to_vec());
  client.on_inbound(&valid_ack, &mut c2g).expect("accept valid handshake");
  assert_eq!(client.state(), EdgeSessionState::Active);
  assert_eq!(client.credits().available(), 0);

  for bad_payload in [vec![], vec![0x01], vec![0x00, 0x01, 0x02]] {
    let bad_grant = EdgeFrame::new(3, EdgeFrameKind::CreditGrant, bad_payload);
    assert_eq!(client.on_inbound(&bad_grant, &mut c2g), Err(EdgeLinkError::MalformedFrame));
    assert_eq!(client.credits().available(), 0);
  }
}

#[test]
fn inbound_oversized_ping_is_rejected_on_both_gateway_and_client() {
  let profile = EdgeProfile::constrained();
  let mut client = EdgeClientBridge::new(profile);
  let mut gateway = EdgeGatewayProxy::new(profile);
  let mut c2g = InMemoryLink::default();
  let mut g2c = InMemoryLink::default();

  client.connect().expect("connect");
  client.on_link_opened(&mut c2g).expect("open link");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);

  let oversized = vec![0xAB; usize::from(profile.max_frame_bytes()) + 1];
  let ping = EdgeFrame::new(99, EdgeFrameKind::Ping, oversized);

  assert_eq!(gateway.on_inbound(&ping, &mut g2c), Err(EdgeLinkError::FrameTooLarge));
  assert!(g2c.pop().is_none());

  assert_eq!(client.on_inbound(&ping, &mut c2g), Err(EdgeLinkError::FrameTooLarge));
  assert!(c2g.pop().is_none());
}

fn activate_pair(profile: EdgeProfile) -> (EdgeClientBridge, EdgeGatewayProxy, InMemoryLink, InMemoryLink) {
  let mut client = EdgeClientBridge::new(profile);
  let mut gateway = EdgeGatewayProxy::new(profile);
  let mut c2g = InMemoryLink::default();
  let mut g2c = InMemoryLink::default();
  client.connect().expect("connect");
  client.on_link_opened(&mut c2g).expect("open link");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  (client, gateway, c2g, g2c)
}

#[test]
fn gateway_rejects_data_beyond_granted_credits() {
  let profile = EdgeProfile::constrained();
  let mut gateway = EdgeGatewayProxy::new(profile);
  let mut g2c = InMemoryLink::default();

  let handshake = EdgeFrame::new(1, EdgeFrameKind::Handshake, 1u16.to_be_bytes().to_vec());
  gateway.on_inbound(&handshake, &mut g2c).expect("handshake with 1 credit");
  assert_eq!(gateway.credits_granted(), 1);
  let _ack = g2c.pop().expect("handshake ack emitted");

  let first = EdgeFrame::new(2, EdgeFrameKind::Data, b"ok".to_vec());
  gateway.on_inbound(&first, &mut g2c).expect("first data uses granted credit");
  assert_eq!(gateway.drain_delivered(), vec![b"ok".to_vec()]);

  let over_credit = EdgeFrame::new(3, EdgeFrameKind::Data, b"excess".to_vec());
  assert_eq!(gateway.on_inbound(&over_credit, &mut g2c), Err(EdgeLinkError::Backpressure));
  assert!(gateway.delivered().is_empty());

  gateway.grant_credits(1, &mut g2c).expect("replenish 1 credit");
  let _grant = g2c.pop().expect("credit grant emitted");
  gateway.on_inbound(&over_credit, &mut g2c).expect("data accepted after grant");
  assert_eq!(gateway.delivered(), &[b"excess".to_vec()]);
}

#[test]
fn inbound_data_buffers_enforce_profile_queue_limit() {
  let profile = EdgeProfile::constrained();
  let (mut client, mut gateway, mut c2g, mut g2c) = activate_pair(profile);
  let limit = usize::from(profile.max_outbound_queue());

  for idx in 0..limit {
    client.send_data(vec![idx as u8], &mut c2g).expect("send within limit");
  }
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.delivered().len(), limit);

  gateway.grant_credits(1, &mut g2c).expect("grant 1 credit");
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  let extra = EdgeFrame::new(100, EdgeFrameKind::Data, b"blocked".to_vec());
  assert_eq!(gateway.on_inbound(&extra, &mut g2c), Err(EdgeLinkError::Backpressure));
  assert_eq!(gateway.delivered().len(), limit);

  let _drained = gateway.drain_delivered();
  gateway.on_inbound(&extra, &mut g2c).expect("accepted after drain");
  assert_eq!(gateway.delivered().len(), 1);

  for idx in 0..limit {
    let seq = 50 + idx as u32;
    let inbound = EdgeFrame::new(seq, EdgeFrameKind::Data, vec![idx as u8]);
    client.on_inbound(&inbound, &mut c2g).expect("client buffers up to limit");
  }
  let overflow = EdgeFrame::new(99, EdgeFrameKind::Data, b"overflow".to_vec());
  assert_eq!(client.on_inbound(&overflow, &mut c2g), Err(EdgeLinkError::Backpressure));
  assert_eq!(client.drain_received().len(), limit);
  client.on_inbound(&overflow, &mut c2g).expect("client accepts after drain");
}

#[test]
fn duplicate_and_stale_frames_are_rejected_without_reapplying_effects() {
  let profile = EdgeProfile::constrained();
  let (mut client, mut gateway, mut c2g, mut g2c) = activate_pair(profile);

  client.send_data(b"one".to_vec(), &mut c2g).expect("send data");
  let data_frame = c2g.pop().expect("data frame");
  gateway.on_inbound(&data_frame, &mut g2c).expect("deliver once");
  assert_eq!(gateway.on_inbound(&data_frame, &mut g2c), Err(EdgeLinkError::MalformedFrame));
  assert_eq!(gateway.delivered().len(), 1);

  client.send_data(b"two".to_vec(), &mut c2g).expect("consume second credit");
  let _ = c2g.pop();
  assert_eq!(client.credits().available(), profile.initial_credits() - 2);

  gateway.grant_credits(1, &mut g2c).expect("emit credit grant");
  let grant_frame = g2c.pop().expect("credit grant frame");
  client.on_inbound(&grant_frame, &mut c2g).expect("apply credit grant once");
  let credits_after_grant = client.credits().available();
  assert_eq!(client.on_inbound(&grant_frame, &mut c2g), Err(EdgeLinkError::MalformedFrame));
  assert_eq!(client.credits().available(), credits_after_grant);

  // Stale frame from closed session is rejected after reconnect
  client.on_link_closed().expect("client close");
  gateway.on_peer_disconnected().expect("gateway close");
  client.on_backoff_elapsed().expect("backoff");
  client.on_link_opened(&mut c2g).expect("re-handshake");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  assert_eq!(gateway.on_inbound(&data_frame, &mut g2c), Err(EdgeLinkError::MalformedFrame));
}

#[test]
fn malformed_handshake_payload_is_rejected_without_activating_gateway() {
  let profile = EdgeProfile::constrained();
  let mut gateway = EdgeGatewayProxy::new(profile);
  let mut g2c = InMemoryLink::default();

  for bad_payload in [vec![], vec![0x01], vec![0x00, 0x01, 0x02]] {
    let bad = EdgeFrame::new(1, EdgeFrameKind::Handshake, bad_payload);
    assert_eq!(gateway.on_inbound(&bad, &mut g2c), Err(EdgeLinkError::MalformedFrame));
    assert_eq!(gateway.state(), EdgeSessionState::Disconnected);
    assert!(g2c.pop().is_none());
  }
}

#[test]
fn oversized_control_frames_are_rejected_with_frame_too_large() {
  let profile = EdgeProfile::constrained();
  let (mut client, mut gateway, mut c2g, mut g2c) = activate_pair(profile);
  let oversized = vec![0xFF; usize::from(profile.max_frame_bytes()) + 1];

  for kind in [
    EdgeFrameKind::Handshake,
    EdgeFrameKind::CreditGrant,
    EdgeFrameKind::Pong,
    EdgeFrameKind::HandshakeAck,
    EdgeFrameKind::HandshakeReject,
  ] {
    let frame = EdgeFrame::new(200, kind, oversized.clone());
    assert_eq!(gateway.on_inbound(&frame, &mut g2c), Err(EdgeLinkError::FrameTooLarge));
    assert_eq!(client.on_inbound(&frame, &mut c2g), Err(EdgeLinkError::FrameTooLarge));
  }
}

#[test]
fn wire_handshake_reject_transitions_client_out_of_handshaking() {
  let profile = EdgeProfile::constrained();
  let mut client = EdgeClientBridge::new(profile);
  let mut gateway = EdgeGatewayProxy::new(profile);
  let mut c2g = InMemoryLink::default();
  let mut g2c = InMemoryLink::default();

  client.connect().expect("connect");
  client.on_link_opened(&mut c2g).expect("open link");
  assert_eq!(client.state(), EdgeSessionState::Handshaking);

  gateway.reject_handshake(&mut g2c).expect("gateway rejects handshake");
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  assert_eq!(client.state(), EdgeSessionState::Disconnected);
  assert_eq!(client.credits().available(), 0);
  client.connect().expect("client can reconnect after rejection");
}

#[test]
fn retried_handshake_after_lost_ack_resends_ack_idempotently() {
  let profile = EdgeProfile::constrained();
  let mut client = EdgeClientBridge::new(profile);
  let mut gateway = EdgeGatewayProxy::new(profile);
  let mut c2g = InMemoryLink::default();
  let mut g2c = InMemoryLink::default();

  client.connect().expect("connect");
  client.on_link_opened(&mut c2g).expect("open link");
  let first_hs = c2g.pop().expect("handshake");
  gateway.on_inbound(&first_hs, &mut g2c).expect("gateway accepts first handshake");
  let _lost_ack = g2c.pop().expect("first ack lost in transit");

  // Same-seq redelivery resends HandshakeAck without double-granting credits
  gateway.on_inbound(&first_hs, &mut g2c).expect("same-seq handshake retry");
  assert_eq!(gateway.credits_granted(), profile.initial_credits());
  let _second_lost_ack = g2c.pop().expect("resent ack");

  // Newer-seq retry before active traffic also resends HandshakeAck idempotently
  let retried_hs = EdgeFrame::new(first_hs.seq() + 1, EdgeFrameKind::Handshake, first_hs.payload().to_vec());
  gateway.on_inbound(&retried_hs, &mut g2c).expect("newer-seq handshake retry");
  assert_eq!(gateway.credits_granted(), profile.initial_credits());
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  assert_eq!(client.state(), EdgeSessionState::Active);
  assert_eq!(client.credits().available(), profile.initial_credits());

  // After active traffic flows, a later Handshake is rejected as malformed
  let active_data = EdgeFrame::new(retried_hs.seq() + 1, EdgeFrameKind::Data, b"hi".to_vec());
  gateway.on_inbound(&active_data, &mut g2c).expect("active data");
  let late_hs = EdgeFrame::new(retried_hs.seq() + 2, EdgeFrameKind::Handshake, first_hs.payload().to_vec());
  assert_eq!(gateway.on_inbound(&late_hs, &mut g2c), Err(EdgeLinkError::MalformedFrame));
}

#[test]
fn outbound_queue_limit_triggers_backpressure_and_preserves_credits() {
  let profile = EdgeProfile::constrained();
  let (mut client, _gateway, mut c2g, _g2c) = activate_pair(profile);
  let limit = usize::from(profile.max_outbound_queue());

  for idx in 0..limit {
    client.send_ping(vec![idx as u8], &mut c2g).expect("fill outbound queue with pings");
  }
  assert_eq!(client.credits().available(), profile.initial_credits());
  assert_eq!(client.send_data(b"queued-out".to_vec(), &mut c2g), Err(EdgeLinkError::Backpressure));
  assert_eq!(client.credits().available(), profile.initial_credits());
  assert_eq!(client.send_ping(b"ping-out".to_vec(), &mut c2g), Err(EdgeLinkError::Backpressure));
}

#[test]
fn gateway_rejects_invalid_inbound_control_frame_kinds() {
  let profile = EdgeProfile::constrained();
  let (_client, mut gateway, _c2g, mut g2c) = activate_pair(profile);

  for (idx, kind) in
    [EdgeFrameKind::CreditGrant, EdgeFrameKind::Pong, EdgeFrameKind::HandshakeAck, EdgeFrameKind::HandshakeReject]
      .into_iter()
      .enumerate()
  {
    let frame = EdgeFrame::new(50 + idx as u32, kind, 1u16.to_be_bytes().to_vec());
    assert_eq!(gateway.on_inbound(&frame, &mut g2c), Err(EdgeLinkError::MalformedFrame));
  }
}

#[test]
fn grant_credits_while_data_in_flight_does_not_desync_credit_ledgers() {
  let profile = EdgeProfile::constrained();
  let (mut client, mut gateway, mut c2g, mut g2c) = activate_pair(profile);
  let capacity = profile.initial_credits();

  // Client queues a full window of Data frames while they remain in flight.
  for idx in 0..capacity {
    client.send_data(vec![idx as u8], &mut c2g).expect("send within initial credits");
  }
  assert_eq!(client.credits().available(), 0);

  // Gateway ledger is still full (8/8), so grant_credits(8) admits 0 and emits no CreditGrant.
  gateway.grant_credits(capacity, &mut g2c).expect("no-op grant when receiver ledger is full");
  assert!(g2c.pop().is_none());
  assert_eq!(gateway.credits_granted(), capacity);
  assert_eq!(client.credits().available(), 0);

  // Once the 8 in-flight frames arrive and are drained, headroom opens and the next grant fits.
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.drain_delivered().len(), usize::from(capacity));

  gateway.grant_credits(capacity, &mut g2c).expect("grant after in-flight frames freed capacity");
  let grant_frame = g2c.pop().expect("credit grant emitted once headroom opened");
  assert_eq!(grant_frame.kind(), EdgeFrameKind::CreditGrant);
  assert_eq!(grant_frame.payload(), capacity.to_be_bytes());
  client.on_inbound(&grant_frame, &mut c2g).expect("client applies credit grant");
  assert_eq!(client.credits().available(), capacity);

  // A subsequent conforming Data frame succeeds on both client and gateway.
  client.send_data(b"post-drain".to_vec(), &mut c2g).expect("send after replenished grant");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.delivered(), &[b"post-drain".to_vec()]);
}

#[test]
fn grant_credits_advertises_only_admitted_headroom_increment() {
  let client_profile = EdgeProfile::constrained();
  let gateway_profile = EdgeProfile::standard();
  let mut client = EdgeClientBridge::new(client_profile);
  let mut gateway = EdgeGatewayProxy::new(gateway_profile);
  let mut c2g = InMemoryLink::default();
  let mut g2c = InMemoryLink::default();

  client.connect().expect("connect");
  client.on_link_opened(&mut c2g).expect("open link");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  pump_gateway_to_client(&mut g2c, &mut c2g, &mut client);
  assert_eq!(client.credits().available(), client_profile.initial_credits());

  // Deliver 1 frame to free 1 slot, and keep 2 more frames in flight.
  client.send_data(b"d1".to_vec(), &mut c2g).expect("send d1");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.drain_delivered().len(), 1);
  client.send_data(b"d2".to_vec(), &mut c2g).expect("send d2 in flight");
  client.send_data(b"d3".to_vec(), &mut c2g).expect("send d3 in flight");

  // Gateway has headroom 1 under negotiated capacity 8; grant_credits(64) advertises only 1.
  gateway.grant_credits(64, &mut g2c).expect("clamped grant");
  let grant_frame = g2c.pop().expect("credit grant frame");
  assert_eq!(grant_frame.kind(), EdgeFrameKind::CreditGrant);
  assert_eq!(grant_frame.payload(), 1u16.to_be_bytes());
  assert_eq!(gateway.credits_granted(), client_profile.initial_credits() + 1);

  client.on_inbound(&grant_frame, &mut c2g).expect("client applies admitted increment");
  pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  assert_eq!(gateway.drain_delivered().len(), 2);

  // Client holds exactly 6 remaining credits and can deliver all 6 without gateway backpressure.
  assert_eq!(client.credits().available(), client_profile.initial_credits() - 2);
  for idx in 0..client.credits().available() {
    client.send_data(vec![idx as u8], &mut c2g).expect("send remaining credit");
    pump_client_to_gateway(&mut c2g, &mut g2c, &mut gateway);
  }
  assert_eq!(client.credits().available(), 0);
  assert_eq!(gateway.delivered().len(), usize::from(client_profile.initial_credits() - 2));
}
