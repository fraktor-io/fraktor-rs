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

//! Applies socket options.

use std::io::Result;
#[cfg(not(all(unix, not(any(target_os = "solaris", target_os = "illumos")))))]
use std::io::{Error, ErrorKind};
use std::time::Duration;

use fraktor_actor_port::io::options::{InetSocketOption, OptionPhase, SocketOption, SocketOptions, TcpSocketOption};
use fraktor_actor_port::io::udp::UdpSocketOption;
use socket2::Socket;

#[cfg(test)]
#[path = "options_test.rs"]
mod tests;

/// Applies the options of a TCP socket that belong to `phase`, in their order.
pub fn apply_tcp_options(socket: &Socket, options: &SocketOptions, phase: OptionPhase) -> Result<()> {
  options.in_phase(phase).try_for_each(|option| match option {
    | SocketOption::Inet(option) => apply_inet(socket, option),
    | SocketOption::Tcp(TcpSocketOption::KeepAlive(on)) => socket.set_keepalive(on),
    | SocketOption::Tcp(TcpSocketOption::OobInline(on)) => socket.set_out_of_band_inline(on),
    | SocketOption::Tcp(TcpSocketOption::TcpNoDelay(on)) => socket.set_tcp_nodelay(on),
  })
}

/// Applies the options of a datagram socket before its bind, in their order. Those that Pekko applies after
/// the connect of a TCP socket have no hook here (`Inet.scala:156-170`).
pub fn apply_udp_options(socket: &Socket, options: &[UdpSocketOption]) -> Result<()> {
  options.iter().try_for_each(|option| match *option {
    | UdpSocketOption::Broadcast(on) => socket.set_broadcast(on),
    | UdpSocketOption::Inet(option) if option.phase() == OptionPhase::BeforeBind => apply_inet(socket, option),
    | UdpSocketOption::Inet(_) => Ok(()),
  })
}

/// Makes the close of `socket` a reset.
pub fn close_with_reset(socket: &Socket) -> Result<()> {
  socket.set_linger(Some(Duration::ZERO))
}

fn apply_inet(socket: &Socket, option: InetSocketOption) -> Result<()> {
  match option {
    | InetSocketOption::ReceiveBufferSize(size) => {
      socket.set_recv_buffer_size(usize::try_from(size.bytes()).unwrap_or(usize::MAX))
    },
    | InetSocketOption::SendBufferSize(size) => {
      socket.set_send_buffer_size(usize::try_from(size.bytes()).unwrap_or(usize::MAX))
    },
    | InetSocketOption::ReuseAddress(on) => socket.set_reuse_address(on),
    | InetSocketOption::ReusePort(on) => set_reuse_port(socket, on),
    | InetSocketOption::TrafficClass(class) => set_traffic_class(socket, class),
  }
}

#[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
fn set_reuse_port(socket: &Socket, on: bool) -> Result<()> {
  socket.set_reuse_port(on)
}

/// The host has no `SO_REUSEPORT`, so the channel of the JVM throws an `UnsupportedOperationException`.
#[cfg(not(all(unix, not(any(target_os = "solaris", target_os = "illumos")))))]
fn set_reuse_port(_: &Socket, _: bool) -> Result<()> {
  Err(Error::new(ErrorKind::Unsupported, "SO_REUSEPORT is not supported on this host"))
}

/// Sets the octet in the family of the socket. `java.net.Socket.setTrafficClass` is a hint that a host may
/// ignore, and Windows has no option for IPv6.
fn set_traffic_class(socket: &Socket, class: u8) -> Result<()> {
  if !socket.local_addr()?.is_ipv6() {
    return socket.set_tos_v4(u32::from(class));
  }
  #[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "freebsd",
    target_os = "openbsd",
    target_os = "netbsd",
    target_os = "dragonfly"
  ))]
  socket.set_tclass_v6(u32::from(class))?;
  Ok(())
}
