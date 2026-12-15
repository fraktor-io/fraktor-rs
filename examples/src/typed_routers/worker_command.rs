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

//! Commands handled by routed worker actors.

/// Protocol of the routed worker actor (mirrors `Worker.Command` in `RouterSpec.scala`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkerCommand {
  /// Standard unicast work item routed to a single routee.
  DoLog {
    /// Text payload logged and reported by the handling routee.
    text: String,
  },
  /// Broadcast work item routed to every routee in a pool configured with a broadcast predicate.
  DoBroadcastLog {
    /// Text payload logged and reported by every routee.
    text: String,
  },
  /// Keyed work item routed by consistent hashing over `key`.
  DoKeyedLog {
    /// Partition key mapped onto the consistent hashing ring.
    key: String,
    /// Text payload logged and reported by the owning routee.
    text: String,
  },
}

impl WorkerCommand {
  /// Returns `true` when this command should be broadcast to all routees.
  #[must_use]
  pub const fn is_broadcast(&self) -> bool {
    matches!(self, Self::DoBroadcastLog { .. })
  }

  /// Returns the routing key used by consistent-hashing routers.
  #[must_use]
  pub fn hash_key(&self) -> String {
    match self {
      | Self::DoKeyedLog { key, .. } => key.clone(),
      | Self::DoLog { text } | Self::DoBroadcastLog { text } => text.clone(),
    }
  }
}
