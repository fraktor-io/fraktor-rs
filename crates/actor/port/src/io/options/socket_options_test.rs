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

//! Unit tests for [`SocketOptions`](super::SocketOptions).

use alloc::vec::Vec;

use super::{OptionPhase, SocketOption, SocketOptions};
use crate::io::options::{InetSocketOption, SocketBufferSize, TcpSocketOption};

/// Pekko v2.0.0 `Inet.scala:117-147` applies before bind, `Inet.scala:155-169` and `Tcp.scala:76-102`
/// after connect.
#[test]
fn every_option_has_the_phase_of_pekko_and_keeps_its_order() {
  let size = SocketBufferSize::new(8).expect("8 is positive");
  let before = [
    InetSocketOption::ReusePort(true),
    InetSocketOption::ReuseAddress(true),
    InetSocketOption::ReceiveBufferSize(size),
    InetSocketOption::ReuseAddress(false),
  ]
  .map(SocketOption::Inet);
  let after = [
    SocketOption::from(TcpSocketOption::TcpNoDelay(false)),
    InetSocketOption::TrafficClass(255).into(),
    TcpSocketOption::KeepAlive(true).into(),
    InetSocketOption::SendBufferSize(size).into(),
    TcpSocketOption::OobInline(true).into(),
    TcpSocketOption::TcpNoDelay(true).into(),
  ];
  let options: SocketOptions = after[..3].iter().chain(&before).chain(&after[3..]).copied().collect();

  assert_eq!(options.in_phase(OptionPhase::BeforeBind).collect::<Vec<_>>(), before);
  assert_eq!(options.in_phase(OptionPhase::AfterConnect).collect::<Vec<_>>(), after);
}

#[test]
fn inet_options_keep_their_hooks_at_payload_boundaries_and_when_wrapped() {
  let size = SocketBufferSize::new(i32::MAX).expect("the largest size is positive");
  for (option, expected) in [
    (InetSocketOption::ReceiveBufferSize(size), OptionPhase::BeforeBind),
    (InetSocketOption::ReuseAddress(false), OptionPhase::BeforeBind),
    (InetSocketOption::ReusePort(false), OptionPhase::BeforeBind),
    (InetSocketOption::SendBufferSize(size), OptionPhase::AfterConnect),
    (InetSocketOption::TrafficClass(0), OptionPhase::AfterConnect),
  ] {
    assert_eq!(option.phase(), expected);
    assert_eq!(SocketOption::Inet(option).phase(), expected);
  }
}
