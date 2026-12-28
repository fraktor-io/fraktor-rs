// SPDX-License-Identifier: Apache-2.0

//! Connections that the session spec leaves out, because the session never sees them.

use fraktor_edge_kernel_domain::{offline::EdgeOfflinePolicy, EdgeProfile};
use fraktor_edge_port::frame::EdgeFrameKind;

use crate::{host::Host, raw_device::RawDevice};

#[tokio::test]
async fn connections_wait_for_their_first_frame_side_by_side() {
  let host = Host::start("silent-connections", EdgeOfflinePolicy::DropNewest).await;
  let mut current = RawDevice::new(host.raw_connection().await);
  current.greet(8).await;

  let mut silent = Vec::new();
  for _ in 0..EdgeProfile::constrained().max_waiting_connections() {
    silent.push(RawDevice::new(host.raw_connection().await));
  }
  let mut surplus = RawDevice::new(host.raw_connection().await);
  assert_eq!(surplus.read_to_end().await, [], "no place is free");
  current.settle().await;

  silent.remove(1).greet(8).await;
  assert_eq!(current.read_to_end().await, [], "the device has come back");

  RawDevice::new(host.raw_connection().await).greet(8).await;
  host.shutdown().await;
}

#[tokio::test]
async fn a_burst_longer_than_one_turn_is_handled_to_its_end() {
  let host = Host::start("burst", EdgeOfflinePolicy::DropNewest).await;
  let mut device = RawDevice::new(host.raw_connection().await);
  device.greet(8).await;
  for _ in 0..100 {
    device.repeat_a_number(&[0, 0, 0, 1, 7]).await;
  }
  assert_eq!(device.settle().await, [], "a repeated frame gets no answer");
  host.shutdown().await;
}

#[tokio::test]
async fn half_a_greeting_leaves_the_current_connection_alone() {
  let host = Host::start("half-a-greeting", EdgeOfflinePolicy::DropNewest).await;
  let mut current = RawDevice::new(host.raw_connection().await);
  current.greet(8).await;

  let mut broken = RawDevice::new(host.raw_connection().await);
  broken.send(EdgeFrameKind::Handshake, &[0, 8]).await;
  assert_eq!(broken.read_to_end().await, []);
  assert_eq!(current.settle().await, []);
  host.shutdown().await;
}

#[tokio::test]
async fn stopping_the_gateway_resets_the_connection() {
  let host = Host::start("reset-connection", EdgeOfflinePolicy::DropNewest).await;
  let mut device = RawDevice::new(host.raw_connection().await);
  device.greet(8).await;
  let mut waiting = RawDevice::new(host.raw_connection().await);
  // The gateway accepts in order, so it has accepted the waiting connection once this one is served.
  device = RawDevice::new(host.raw_connection().await);
  device.greet(8).await;
  host.stop_gateway().await;
  device.expect_reset().await;
  waiting.expect_reset().await;
  host.shutdown().await;
}

#[tokio::test]
async fn stopping_the_gateway_closes_the_listener_although_its_recipe_lives_on() {
  let host = Host::start("closed-listener", EdgeOfflinePolicy::DropNewest).await;
  host.stop_gateway().await;
  host.expect_refused_connection().await;
  host.shutdown().await;
}
