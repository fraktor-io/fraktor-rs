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

//! The standard socket hooks of Pekko v2.0.0.

use super::SocketOptionKind;
use crate::io::{InetOptionKind, SocketOptionPhase};

#[test]
fn wrapping_an_inet_option_preserves_its_listener_and_connection_hooks() {
  for (option, expected) in [
    (InetOptionKind::ReceiveBufferSize, SocketOptionPhase::BeforeBind),
    (InetOptionKind::ReuseAddress, SocketOptionPhase::BeforeBind),
    (InetOptionKind::ReusePort, SocketOptionPhase::BeforeBind),
    (InetOptionKind::SendBufferSize, SocketOptionPhase::AfterConnect),
    (InetOptionKind::TrafficClass, SocketOptionPhase::AfterConnect),
  ] {
    assert_eq!(option.phase(), expected);
    assert_eq!(SocketOptionKind::Inet(option).phase(), expected);
  }
}

#[test]
fn tcp_overrides_only_the_connected_socket_hook() {
  for option in [SocketOptionKind::KeepAlive, SocketOptionKind::OobInline, SocketOptionKind::TcpNoDelay] {
    assert_eq!(option.phase(), SocketOptionPhase::AfterConnect);
  }
}
