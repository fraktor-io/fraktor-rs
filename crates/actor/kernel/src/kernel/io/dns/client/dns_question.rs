// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A question for a name server.

use alloc::string::String;

/// What a DNS client is asked to find out about a name.
///
/// Mirrors `DnsClient.DnsQuestion` with its cases `Question4`, `Question6` and `SrvQuestion`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DnsQuestion {
  /// Asks for the IPv4 addresses.
  Question4 {
    /// The id of the question.
    id: i16,
    /// The name asked about.
    name: String,
  },
  /// Asks for the IPv6 addresses.
  Question6 {
    /// The id of the question.
    id: i16,
    /// The name asked about.
    name: String,
  },
  /// Asks for the service locations.
  Srv {
    /// The id of the question.
    id: i16,
    /// The name asked about.
    name: String,
  },
}

impl DnsQuestion {
  /// Returns the id of the question.
  #[must_use]
  pub const fn id(&self) -> i16 {
    match self {
      | Self::Question4 { id, .. } | Self::Question6 { id, .. } | Self::Srv { id, .. } => *id,
    }
  }

  /// Returns the name asked about.
  #[must_use]
  pub fn name(&self) -> &str {
    match self {
      | Self::Question4 { name, .. } | Self::Question6 { name, .. } | Self::Srv { name, .. } => name,
    }
  }
}
