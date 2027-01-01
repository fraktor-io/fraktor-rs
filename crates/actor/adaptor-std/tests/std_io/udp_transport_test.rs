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

//! `StdUdpTransport` on the loopback of the host.

use std::net::{Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::mpsc::RecvTimeoutError;
use std::sync::Arc;
use std::time::Duration;

use super::{Bench, EventLog, ANY, SELECTOR};
use crate::test_support::dilated;
use fraktor_actor_adaptor_std::io::udp::StdUdpTransport;
use fraktor_actor_port::io::errors::{IoError, IoErrorKind, IoPhase};
use fraktor_actor_port::io::ids::{ChannelKey, SelectorId};
#[cfg(unix)]
use fraktor_actor_port::io::options::InetSocketOption;
use fraktor_actor_port::io::requests::{CloseMode, Interest};
use fraktor_actor_port::io::udp::outcomes::{UdpRecvOutcome, UdpSendOutcome};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketChannel, UdpTransport};
use fraktor_actor_port::io::IoEvent;

struct Udp {
  transport: StdUdpTransport,
  bench: Bench,
}

type Channel = Box<dyn UdpSocketChannel>;

impl Udp {
  fn new() -> Self {
    let transport = StdUdpTransport::new();
    let bench = Bench::open(|sink| transport.open_selector(SELECTOR, sink).expect("a selector opens"), |_, _| {});
    Self { transport, bench }
  }

  fn request(&self, request: UdpOpenRequest) -> Result<(ChannelKey, Channel, SocketAddr), IoError> {
    let (key, op) = (self.bench.key(), self.bench.op());
    let is_connect = matches!(request, UdpOpenRequest::Connect { .. });
    let channel = self.transport.open(key, op, request)?;
    match self.bench.log.next() {
      | IoEvent::Bound { key: k, op: o, local } if !is_connect && (k, o) == (key, op) => Ok((key, channel, local)),
      | IoEvent::Connected { key: k, op: o, local, .. } if is_connect && (k, o) == (key, op) => {
        Ok((key, channel, local))
      },
      | other => panic!("{other:?} is not the end of the open"),
    }
  }

  fn bind(&self, local: SocketAddr) -> (ChannelKey, Channel, SocketAddr) {
    self.request(UdpOpenRequest::Bind { local, options: Vec::new() }).expect("a free address")
  }

  fn connect(&self, remote: SocketAddr) -> (ChannelKey, Channel, SocketAddr) {
    self.request(UdpOpenRequest::Connect { remote, local: None, options: Vec::new() }).expect("a peer")
  }

  fn sender(&self) -> (ChannelKey, Channel, SocketAddr) {
    self.request(UdpOpenRequest::SimpleSender { options: Vec::new() }).expect("a socket")
  }

  /// Waits for a datagram and reads it.
  fn receive(&self, key: ChannelKey, channel: &mut Channel) -> (Vec<u8>, SocketAddr) {
    self.bench.ready(key, Interest::Read);
    let mut buffer = [0; 8];
    match channel.try_recv(&mut buffer) {
      | Ok(UdpRecvOutcome::Received { len, peer }) => (buffer[..len].to_vec(), peer),
      | other => panic!("{other:?} is no datagram"),
    }
  }
}

#[test]
fn carries_datagrams_between_bound_sockets() {
  let udp = Udp::new();
  let ((left_key, mut left, left_address), (right_key, mut right, right_address)) = (udp.bind(ANY), udp.bind(ANY));
  assert_eq!(left.try_recv(&mut [0; 8]), Ok(UdpRecvOutcome::WouldBlock));
  assert_eq!(left.try_send_to(b"question", right_address), Ok(UdpSendOutcome::Sent));
  assert_eq!(udp.receive(right_key, &mut right), (b"question".to_vec(), left_address));
  assert_eq!(right.try_send_to(b"", left_address), Ok(UdpSendOutcome::Sent));
  assert_eq!(udp.receive(left_key, &mut left), (Vec::new(), right_address), "an empty datagram is one");
  assert_eq!(right.try_send_to(b"too long for it", left_address), Ok(UdpSendOutcome::Sent));
  assert_eq!(udp.receive(left_key, &mut left), (b"too long".to_vec(), right_address), "the rest is lost");
  assert_eq!(left.try_recv(&mut [0; 8]), Ok(UdpRecvOutcome::WouldBlock));
  udp.bench.is_quiet();
}

#[test]
fn sends_from_a_socket_without_an_address_to_both_families() {
  let udp = Udp::new();
  let (_, mut sender, local) = udp.sender();
  assert_eq!(local.port(), 0);
  let mut peers = vec![ANY];
  // A host may have no IPv6.
  peers.extend(UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).map(|_| SocketAddr::from((Ipv6Addr::LOCALHOST, 0))));
  for local in peers {
    let (key, mut peer, address) = udp.bind(local);
    assert_eq!(sender.try_send_to(b"hello", address), Ok(UdpSendOutcome::Sent));
    let (datagram, from) = udp.receive(key, &mut peer);
    assert_eq!((datagram.as_slice(), from.ip()), (&b"hello"[..], local.ip()), "the family of the peer");
  }
}

#[test]
fn keeps_a_connected_socket_to_its_peer() {
  let udp = Udp::new();
  let (server_key, mut server, address) = udp.bind(ANY);
  let (client_key, mut client, local) = udp.connect(address);
  let (_, mut stranger, _) = udp.bind(ANY);
  assert_eq!(client.try_send(b"question"), Ok(UdpSendOutcome::Sent));
  assert_eq!(udp.receive(server_key, &mut server), (b"question".to_vec(), local));
  assert_eq!(stranger.try_send_to(b"noise", local), Ok(UdpSendOutcome::Sent));
  assert_eq!(server.try_send_to(b"answer", local), Ok(UdpSendOutcome::Sent));
  assert_eq!(udp.receive(client_key, &mut client), (b"answer".to_vec(), address));
  assert_eq!(client.try_recv(&mut [0; 8]), Ok(UdpRecvOutcome::WouldBlock));
}

#[test]
fn stays_usable_after_a_datagram_that_nobody_took() {
  let udp = Udp::new();
  let (server_key, _server, address) = udp.bind(ANY);
  let (client_key, mut client, local) = udp.connect(address);
  udp.bench.close(server_key, CloseMode::Graceful);
  assert_eq!(client.try_send(b"lost"), Ok(UdpSendOutcome::Sent));
  udp.bench.ready(client_key, Interest::Read);
  assert_eq!(client.try_recv(&mut [0; 8]), Ok(UdpRecvOutcome::PeerUnreachable));
  let (server_key, mut server, _) = udp.bind(address);
  assert_eq!(client.try_send(b"again"), Ok(UdpSendOutcome::Sent));
  assert_eq!(udp.receive(server_key, &mut server), (b"again".to_vec(), local));
}

#[test]
fn refuses_a_datagram_that_is_too_long() {
  let udp = Udp::new();
  let (_, mut sender, address) = udp.bind(ANY);
  let error = sender.try_send_to(&vec![0; 70_000], address).expect_err("no datagram is so long");
  assert_eq!(error.phase(), IoPhase::Write);
}

#[test]
fn leaves_nothing_of_a_socket_that_does_not_open() {
  let udp = Udp::new();
  let (key, mut channel, address) = udp.bind(ANY);
  let bind = UdpOpenRequest::Bind { local: address, options: Vec::new() };
  let connect = UdpOpenRequest::Connect { remote: address, local: Some(address), options: Vec::new() };
  for request in [bind, connect] {
    let Err(error) = udp.request(request) else { panic!("the address is in use") };
    assert_eq!((error.kind(), error.phase()), (IoErrorKind::AddressInUse, IoPhase::Bind));
  }
  udp.bench.is_quiet();
  udp.bench.close(key, CloseMode::Abort);
  assert_eq!(channel.try_recv(&mut [0; 8]).expect_err("the socket is gone").kind(), IoErrorKind::Closed);
  assert_eq!(udp.bind(address).2, address);
}

#[cfg(unix)]
#[test]
fn shares_an_address_between_sockets_that_ask_for_it() {
  let udp = Udp::new();
  let bind = |local| {
    let options = vec![InetSocketOption::ReusePort(true).into()];
    udp.request(UdpOpenRequest::Bind { local, options }).expect("a shared port").2
  };
  let first = bind(ANY);
  assert_eq!(bind(first), first);
}

/// Two actor systems that share the transport both number their selectors from 0.
#[test]
fn keeps_a_running_selector_when_another_asks_for_its_id() {
  let udp = Udp::new();
  let (sink, other_end) = EventLog::sink(&Arc::default(), |_| {});
  let Err(error) = udp.transport.open_selector(SELECTOR, sink) else { panic!("the id is in use") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Other, IoPhase::Open));
  let end = other_end.recv_timeout(dilated(Duration::from_secs(10)));
  assert_eq!(end, Err(RecvTimeoutError::Disconnected), "nothing is left of the other selector");

  let (key, mut channel, address) = udp.bind(ANY);
  assert_eq!(channel.try_send_to(b"hello", address), Ok(UdpSendOutcome::Sent));
  assert_eq!(udp.receive(key, &mut channel), (b"hello".to_vec(), address), "the first selector has the socket");
}

/// The first selector is still there, and its thread may be too.
#[test]
fn gives_the_id_of_a_selector_that_was_shut_down_to_the_next() {
  let Udp { transport, bench: first } = Udp::new();
  first.selector.shutdown();
  let second = Bench::open(|sink| transport.open_selector(SELECTOR, sink).expect("the id is free"), |_, _| {});
  let udp = Udp { transport, bench: second };
  udp.bind(ANY);
  assert_eq!(first.last_events(), [], "the first selector has nothing of it");
}

#[test]
fn opens_sockets_only_at_a_selector_that_runs() {
  let udp = Udp::new();
  let taken = UdpSocket::bind(ANY).and_then(|socket| Ok((socket.local_addr()?, socket))).expect("a free port");
  // A selector that is asked after the socket is opened would find the address in use.
  let request = || UdpOpenRequest::Bind { local: taken.0, options: Vec::new() };
  let strange = ChannelKey::new(SelectorId::new(8), 0, 0);
  let Err(error) = udp.transport.open(strange, udp.bench.op(), request()) else { panic!("no such selector") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Closed, IoPhase::Open));

  let (key, mut channel, address) = udp.bind(ANY);
  udp.bench.selector.shutdown();
  assert_eq!(udp.bench.last_events(), [IoEvent::Closed { key }]);
  assert_eq!(channel.try_send_to(b"x", address).expect_err("the socket is gone").kind(), IoErrorKind::Closed);
  let Err(error) = udp.transport.open(udp.bench.key(), udp.bench.op(), request()) else { panic!("it has ended") };
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Closed, IoPhase::Open));
}
