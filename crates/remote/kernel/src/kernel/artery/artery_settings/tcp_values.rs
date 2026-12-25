// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `pekko.remote.artery.advanced.tcp` (`ArterySettings.scala:283-294`).

use alloc::string::String;
use core::time::Duration;

/// The settings of the `tcp` and `tls-tcp` transports, with the defaults of `reference.conf`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpValues {
  /// `connection-timeout`.
  pub connection_timeout: Duration,
  /// `outbound-client-hostname`. `None` lets the system choose the local address.
  pub outbound_client_hostname: Option<String>,
}

impl Default for TcpValues {
  fn default() -> Self {
    Self { connection_timeout: Duration::from_secs(5), outbound_client_hostname: None }
  }
}
