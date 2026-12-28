// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How the ends of a simulated connection close (`TcpConnection.scala:125-164,285-344`), which new
//! connections a node does not get (`ThrottlerTransportAdapter.scala:305-312,339-342,499-515`), and that
//! the network is freed with its last owner.

mod support {
  mod connection_pair;
  mod test_nodes;

  pub(super) use connection_pair::{events, read, ConnectionPair};
  pub(super) use test_nodes::TestNodes;
}

use std::{sync::Arc, time::Duration};

use fraktor_remote_port::tcp::{ConnectionCloseCommand, ConnectionEvent};
use fraktor_remote_testkit::{
  testconductor::{
    network::{NodeKey, SimulatedNetwork},
    throttle_domain::{Direction, ThrottleMode},
  },
  FakeClock,
};

use support::{events, read, ConnectionPair, TestNodes};

fn open() -> (Arc<FakeClock>, SimulatedNetwork, ConnectionPair) {
  let clock = Arc::new(FakeClock::new(2_000_000_000));
  let network = SimulatedNetwork::new(clock.clone());
  let pair = ConnectionPair::open(&network);
  (clock, network, pair)
}

/// `a` sends 1000 bytes in a second. It has sent as much as it may, and one more write waits.
fn open_with_a_write_that_waits() -> (Arc<FakeClock>, SimulatedNetwork, ConnectionPair) {
  let (clock, network, mut pair) = open();
  let mode = ThrottleMode::from_bits_per_second(8000);
  network.set_throttle(&NodeKey::new("a", 1), &NodeKey::new("b", 1), Direction::Send, mode);
  for tokens in [1000, 1000] {
    pair.a.write(vec![0; tokens]);
    assert_eq!(events(&mut pair.a), [ConnectionEvent::WriteAck]);
    assert_eq!(read(&mut pair.b), [ConnectionEvent::Received(vec![0; tokens])]);
  }
  pair.a.write(vec![7; 100]);
  assert_eq!(events(&mut pair.a), []);
  (clock, network, pair)
}

/// Lets the write that waits go on, and returns what both ends see of it.
fn flush(
  clock: &FakeClock,
  network: &SimulatedNetwork,
  pair: &mut ConnectionPair,
) -> (Vec<ConnectionEvent>, Vec<ConnectionEvent>) {
  assert_eq!(read(&mut pair.b), [], "the end of the output waits for the write");
  clock.advance(Duration::from_millis(100));
  network.run_due();
  let mut heard = events(&mut pair.b);
  heard.extend(read(&mut pair.b));
  (events(&mut pair.a), heard)
}

#[test]
fn unread_input_comes_before_the_confirmation_of_a_close() {
  let (_clock, _network, mut pair) = open();
  pair.a.close(ConnectionCloseCommand::ConfirmedClose);
  assert_eq!(read(&mut pair.b), [ConnectionEvent::PeerClosed]);
  pair.b.write(vec![1]);
  pair.b.write(vec![2]);
  pair.b.close(ConnectionCloseCommand::Close);
  assert_eq!(events(&mut pair.b), [ConnectionEvent::WriteAck, ConnectionEvent::WriteAck, ConnectionEvent::Closed]);
  assert_eq!(events(&mut pair.a), [], "a read finds the end of the peer");
  assert_eq!(read(&mut pair.a), [ConnectionEvent::Received(vec![1])]);
  assert_eq!(read(&mut pair.a), [ConnectionEvent::Received(vec![2])]);
  assert_eq!(read(&mut pair.a), [ConnectionEvent::ConfirmedClosed]);
  assert_eq!(read(&mut pair.a), []);
}

#[test]
fn a_confirmed_close_does_not_skip_input_that_nobody_has_read() {
  let (_clock, _network, mut pair) = open();
  pair.b.write(vec![1]);
  pair.b.close(ConnectionCloseCommand::ConfirmedClose);
  pair.a.close(ConnectionCloseCommand::ConfirmedClose);
  assert_eq!(read(&mut pair.a), [ConnectionEvent::Received(vec![1])]);
  assert_eq!(read(&mut pair.a), [ConnectionEvent::ConfirmedClosed]);
  assert_eq!(read(&mut pair.b), [ConnectionEvent::WriteAck, ConnectionEvent::ConfirmedClosed]);
}

#[test]
fn a_confirmed_close_after_the_end_of_the_peer_is_confirmed_at_once() {
  let (_clock, _network, mut pair) = open();
  pair.b.close(ConnectionCloseCommand::ConfirmedClose);
  assert_eq!(read(&mut pair.a), [ConnectionEvent::PeerClosed]);
  assert_eq!(read(&mut pair.a), [], "there is nothing more to read");
  pair.a.close(ConnectionCloseCommand::ConfirmedClose);
  assert_eq!(events(&mut pair.a), [ConnectionEvent::ConfirmedClosed]);
  assert_eq!(read(&mut pair.b), [ConnectionEvent::ConfirmedClosed]);
}

#[test]
fn a_write_that_waits_comes_before_the_end_of_the_output() {
  let (clock, network, mut pair) = open_with_a_write_that_waits();
  pair.a.close(ConnectionCloseCommand::ConfirmedClose);
  let (told, heard) = flush(&clock, &network, &mut pair);
  assert_eq!(told, [ConnectionEvent::WriteAck]);
  assert_eq!(heard, [ConnectionEvent::Received(vec![7; 100]), ConnectionEvent::PeerClosed]);
}

#[test]
fn a_write_that_waits_comes_before_a_close() {
  let (clock, network, mut pair) = open_with_a_write_that_waits();
  pair.a.close(ConnectionCloseCommand::Close);
  assert_eq!(events(&mut pair.a), []);
  let (told, heard) = flush(&clock, &network, &mut pair);
  assert_eq!(told, [ConnectionEvent::WriteAck, ConnectionEvent::Closed]);
  assert_eq!(heard, [ConnectionEvent::Received(vec![7; 100]), ConnectionEvent::PeerClosed]);
}

#[test]
fn nothing_is_written_after_the_end_of_the_output() {
  let (clock, network, mut pair) = open_with_a_write_that_waits();
  pair.a.close(ConnectionCloseCommand::ConfirmedClose);
  pair.a.write(vec![8]);
  let (_, heard) = flush(&clock, &network, &mut pair);
  assert_eq!(heard, [ConnectionEvent::Received(vec![7; 100]), ConnectionEvent::PeerClosed]);
  pair.a.write(vec![9]);
  assert_eq!(events(&mut pair.a), []);
}

#[test]
fn an_abort_waits_for_nothing() {
  let (clock, network, mut pair) = open_with_a_write_that_waits();
  pair.b.write(vec![1]);
  pair.a.close(ConnectionCloseCommand::ConfirmedClose);
  pair.a.close(ConnectionCloseCommand::Abort);
  assert_eq!(events(&mut pair.a), [ConnectionEvent::Aborted]);
  clock.advance(Duration::from_secs(1));
  network.run_due();
  assert_eq!(read(&mut pair.a), []);
  let heard = read(&mut pair.b);
  assert!(matches!(heard[..], [ConnectionEvent::WriteAck, ConnectionEvent::ErrorClosed(_)]), "{heard:?}");
}

#[test]
fn a_node_does_not_get_a_connection_from_a_node_that_it_drops() {
  let network = SimulatedNetwork::new(Arc::new(FakeClock::new(2_000_000_000)));
  let (a, b) = (NodeKey::new("a", 1), NodeKey::new("b", 1));
  for direction in [Direction::Receive, Direction::Both] {
    network.set_throttle(&b, &a, direction, ThrottleMode::Blackhole);
    let (near, far, _) = ConnectionPair::connect(&network);
    assert!(far.is_none(), "`b` gets a connection that it drops: {direction:?}");
    let mut near = near.expect("`a` is connected before `b` knows who connects");
    assert_eq!(read(&mut near), [ConnectionEvent::PeerClosed]);
    near.write(vec![1]);
    let told = events(&mut near);
    assert!(matches!(told[..], [ConnectionEvent::ErrorClosed(_)]), "{told:?}");

    network.set_throttle(&b, &a, direction, ThrottleMode::Unthrottled);
    let mut pair = ConnectionPair::open(&network);
    pair.a.write(vec![2]);
    assert_eq!(read(&mut pair.b), [ConnectionEvent::Received(vec![2])]);
  }
}

#[test]
fn a_node_gets_its_own_connection_to_a_node_that_it_drops() {
  let network = SimulatedNetwork::new(Arc::new(FakeClock::new(2_000_000_000)));
  let (a, b) = (NodeKey::new("a", 1), NodeKey::new("b", 1));
  network.set_throttle(&a, &b, Direction::Both, ThrottleMode::Blackhole);
  let mut pair = ConnectionPair::open(&network);
  pair.a.write(vec![1]);
  pair.b.write(vec![2]);
  assert_eq!(read(&mut pair.a), [ConnectionEvent::WriteAck]);
  assert_eq!(read(&mut pair.b), [ConnectionEvent::WriteAck]);
}

#[test]
fn open_connections_do_not_keep_the_network() {
  let network = SimulatedNetwork::new(Arc::new(FakeClock::new(0)));
  let mut pair = ConnectionPair::open(&network);
  assert!(pair.network_alive.upgrade().is_some());
  drop(network);
  assert!(pair.network_alive.upgrade().is_none(), "the connections keep the network");
  assert_eq!(read(&mut pair.a), []);
  assert_eq!(read(&mut pair.b), []);
}

#[test]
fn ended_actor_systems_do_not_keep_the_network() {
  let mut nodes = TestNodes::start(Duration::from_secs(10), Arc::new(FakeClock::new(0)));
  let alive = ConnectionPair::open(&nodes.network).network_alive;
  nodes.finish();
  assert!(alive.upgrade().is_some());
  drop(nodes);
  assert!(alive.upgrade().is_none(), "the conductor or a player keeps the network");
}
