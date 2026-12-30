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

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala`.
//!
//! The case of the socket option APIs. The other three (`:33`, `:46` and `:59`) read `SO_REUSEPORT` back
//! from a socket of the operating system, and come with the transport that opens one.

use fraktor_actor_port::io::{
  options::{InetSocketOption, SocketOption},
  udp::UdpSocketOption,
};

// Inet.SO.ReusePort: be available through the Java TCP and UDP socket option APIs
#[test]
fn be_available_through_the_tcp_and_udp_socket_option_apis() {
  assert_eq!(
    SocketOption::from(InetSocketOption::ReusePort(true)),
    SocketOption::Inet(InetSocketOption::ReusePort(true))
  );
  assert_eq!(
    UdpSocketOption::from(InetSocketOption::ReusePort(false)),
    UdpSocketOption::Inet(InetSocketOption::ReusePort(false))
  );
}
