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

//! Cumulative acknowledgement with optional selective negative acknowledgements (`Ack`).

use alloc::vec::Vec;

/// System-message acknowledgement carrying a cumulative sequence number and selective NACKs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryAck {
  /// Highest sequence number cumulatively acknowledged.
  pub cumulative_ack: u64,
  /// Selectively negatively acknowledged sequence numbers.
  pub nacks: Vec<u64>,
}

impl DeliveryAck {
  /// Creates a cumulative acknowledgement without NACKs.
  #[must_use]
  pub const fn cumulative(cumulative_ack: u64) -> Self {
    Self { cumulative_ack, nacks: Vec::new() }
  }
}
