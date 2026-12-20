// SPDX-License-Identifier: Apache-2.0

//! Integration test wiring `EdgeClientBridge` and `EdgeGatewayProxy` over an in-memory link.

use std::collections::VecDeque;

use fraktor_edge_domain::{session::EdgeSessionState, EdgeProfile};
use fraktor_edge_kernel::{EdgeClientBridge, EdgeGatewayProxy};
use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError, EdgeLinkPort};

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
