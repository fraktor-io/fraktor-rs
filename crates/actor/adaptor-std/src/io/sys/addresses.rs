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

//! Addresses of sockets that take IPv4 and IPv6.

use std::io::{Error, ErrorKind, Result};
use std::net::{SocketAddr, SocketAddrV6};

use socket2::{SockAddr, Socket};

/// The address as Pekko shows it. A dual-stack socket names an IPv4 peer by a mapped IPv6 address.
pub fn shown_address(address: &SockAddr) -> Result<SocketAddr> {
  let address = address.as_socket().ok_or_else(|| Error::new(ErrorKind::InvalidData, "no Internet address"))?;
  Ok(match address {
    | SocketAddr::V6(v6) if v6.ip().to_ipv4_mapped().is_some() => {
      SocketAddr::new(address.ip().to_canonical(), address.port())
    },
    | _ => address,
  })
}

/// The address of this side of `socket`.
pub fn local_address(socket: &Socket) -> Result<SocketAddr> {
  shown_address(&socket.local_addr()?)
}

/// `target` in the address family of a socket.
pub const fn address_in_family(target: SocketAddr, is_ipv6: bool) -> SocketAddr {
  match target {
    | SocketAddr::V4(v4) if is_ipv6 => SocketAddr::V6(SocketAddrV6::new(v4.ip().to_ipv6_mapped(), v4.port(), 0, 0)),
    | _ => target,
  }
}
