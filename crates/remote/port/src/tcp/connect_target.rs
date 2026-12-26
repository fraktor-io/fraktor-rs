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

//! Where an outbound connection goes (`Tcp.Connect`).

use alloc::string::String;
use core::time::Duration;

/// The peer of an outbound connection (`ArteryTcpTransport.scala:131-153`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConnectTarget {
  /// The name or the address of the peer. It is resolved for each connection.
  pub host: String,
  /// The port of the peer.
  pub port: u16,
  /// The local name or address to connect from (`outbound-client-hostname`).
  pub local_host: Option<String>,
  /// How long to wait for the connection (`connection-timeout`).
  pub connect_timeout: Duration,
}
