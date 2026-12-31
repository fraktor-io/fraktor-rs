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

//! Ports `InetSocketOptionSpec`, on the sockets that the transports open.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use fraktor_actor_port::io::options::{InetSocketOption, SocketBufferSize, SocketOption, TcpSocketOption};
use fraktor_actor_port::io::requests::{ConnectRequest, ListenRequest};
use fraktor_actor_port::io::udp::{UdpOpenRequest, UdpSocketOption};
use socket2::Socket;

use crate::io::sys::{local_address, start_connecting, PollSet, Readiness};
use crate::io::{tcp, udp};
use crate::tests::dilated;

const V4: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const V6: SocketAddr = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0);

fn listener(local: SocketAddr, options: &[SocketOption]) -> (Socket, SocketAddr) {
  tcp::listen(&ListenRequest { local, backlog: 4, options: options.iter().copied().collect() }).expect("it listens")
}

/// A client of `listener`, and the side of the server. A connection that nobody accepts would stay at the host.
fn connected(listener: &Socket, options: &[SocketOption]) -> (Socket, Socket) {
  let remote = local_address(listener).expect("it listens");
  let request = ConnectRequest { remote, local: None, options: options.iter().copied().collect() };
  let client = tcp::open_client(&request).expect("it opens");
  start_connecting(&client, remote).expect("it connects");
  let mut arrivals = PollSet::default();
  arrivals.push(listener, Readiness { read: true, write: false });
  arrivals.wait(dilated(Duration::from_secs(10))).expect("the host waits");
  let (server, _) = listener.accept().expect("the connection arrives");
  (client, server)
}

fn datagrams(options: &[UdpSocketOption]) -> Socket {
  udp::open(&UdpOpenRequest::Bind { local: V4, options: options.to_vec() }).expect("it binds").socket
}

const fn size(bytes: i32) -> SocketBufferSize {
  SocketBufferSize::new(bytes).expect("a positive size")
}

#[cfg(unix)]
#[test]
fn set_so_reuseport_on_tcp_server_sockets_before_bind() {
  let (socket, _) = listener(V4, &[InetSocketOption::ReusePort(true).into()]);
  assert!(socket.reuse_port().expect("an option of the host"));
  let (socket, _) = listener(V4, &[]);
  assert!(!socket.reuse_port().expect("an option of the host"), "nobody asked for it");
}

#[cfg(unix)]
#[test]
fn set_so_reuseport_on_tcp_client_sockets_before_connect() {
  let (listener, _) = listener(V4, &[]);
  let (socket, _server) = connected(&listener, &[InetSocketOption::ReusePort(true).into()]);
  assert!(socket.reuse_port().expect("an option of the host"));
}

#[cfg(unix)]
#[test]
fn set_so_reuseport_on_udp_sockets_before_bind() {
  let socket = datagrams(&[InetSocketOption::ReusePort(true).into()]);
  assert!(socket.reuse_port().expect("an option of the host"));
}

/// The case of upstream is pending on such a host. The channel throws there.
#[cfg(windows)]
#[test]
fn refuse_so_reuseport_on_a_host_without_it() {
  use fraktor_actor_port::io::errors::{IoErrorKind, IoPhase};
  let options = [InetSocketOption::ReusePort(true)].into_iter().collect();
  let error = tcp::listen(&ListenRequest { local: V4, backlog: 4, options }).expect_err("no such option");
  assert_eq!((error.kind(), error.phase()), (IoErrorKind::Unsupported, IoPhase::Configure));
}

#[test]
fn apply_the_options_of_a_listener_in_their_order() {
  let (socket, _) = listener(V4, &[]);
  assert_eq!(socket.reuse_address().expect("an option of the host"), cfg!(unix), "the default of a server socket");
  let options = [InetSocketOption::ReuseAddress(true).into(), InetSocketOption::ReuseAddress(false).into()];
  let (socket, _) = listener(V4, &options);
  assert!(!socket.reuse_address().expect("an option of the host"), "the last one stays");
}

#[test]
fn apply_each_option_of_a_connection_in_its_phase() {
  for local in [V4, V6] {
    let (listener, _) = listener(local, &[]);
    let options: [SocketOption; 7] = [
      InetSocketOption::ReceiveBufferSize(size(20_000)).into(),
      InetSocketOption::ReuseAddress(true).into(),
      InetSocketOption::SendBufferSize(size(30_000)).into(),
      InetSocketOption::TrafficClass(8).into(),
      TcpSocketOption::KeepAlive(true).into(),
      TcpSocketOption::OobInline(true).into(),
      TcpSocketOption::TcpNoDelay(false).into(),
    ];
    let (socket, _server) = connected(&listener, &options);
    assert!(socket.reuse_address().expect("an option of the host"));
    assert!(socket.recv_buffer_size().expect("an option of the host") >= 20_000);
    assert!(!socket.keepalive().expect("an option of the host"), "not before the connect");
    tcp::complete_connect(&socket, &options.into_iter().collect()).expect("the options of a connection");
    assert!(socket.keepalive().expect("an option of the host"));
    assert!(socket.out_of_band_inline().expect("an option of the host"));
    assert!(!socket.tcp_nodelay().expect("an option of the host"), "the option wins over the default");
    assert!(socket.send_buffer_size().expect("an option of the host") >= 30_000);
    #[cfg(unix)]
    assert_eq!(if local.is_ipv4() { socket.tos_v4() } else { socket.tclass_v6() }.expect("an option of the host"), 8);
  }
}

#[test]
fn turn_off_the_delay_of_a_connection_by_default() {
  let (listener, _) = listener(V4, &[]);
  let (socket, _server) = connected(&listener, &[]);
  tcp::complete_connect(&socket, &[TcpSocketOption::KeepAlive(false)].into_iter().collect()).expect("no other option");
  assert!(socket.tcp_nodelay().expect("an option of the host"));
}

#[test]
fn leave_the_options_of_a_tcp_connection_out_of_a_datagram_socket() {
  let plain = datagrams(&[]);
  let socket = datagrams(&[
    UdpSocketOption::Broadcast(true),
    InetSocketOption::TrafficClass(8).into(),
    InetSocketOption::SendBufferSize(size(30_000)).into(),
  ]);
  assert!(socket.broadcast().expect("an option of the host"));
  assert_eq!(socket.tos_v4().expect("an option of the host"), 0);
  let sizes = (socket.send_buffer_size(), plain.send_buffer_size());
  assert_eq!(sizes.0.expect("an option of the host"), sizes.1.expect("an option of the host"));
}
