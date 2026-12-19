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

//! Reachability lifecycle of a remote node tracked by `RemoteWatcher`
//! (`RemoteWatcher.scala:60-61,179-260`).

/// Reachability status of a remote node tracked by `RemoteWatcher`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeReachability {
  /// The node is currently considered reachable (or has not yet missed heartbeats).
  Reachable,
  /// The failure detector marked the node unreachable and `AddressTerminated` was emitted,
  /// while quarantine has not yet sealed recovery.
  Unreachable,
  /// The node has been quarantined; re-reachable recovery and heartbeats are blocked.
  Quarantined,
}

impl NodeReachability {
  /// Returns `true` when the node is reachable.
  #[must_use]
  pub const fn is_reachable(&self) -> bool {
    matches!(self, Self::Reachable)
  }

  /// Returns `true` when the node is unreachable and not yet quarantined.
  #[must_use]
  pub const fn is_unreachable(&self) -> bool {
    matches!(self, Self::Unreachable)
  }

  /// Returns `true` when the node has been quarantined.
  #[must_use]
  pub const fn is_quarantined(&self) -> bool {
    matches!(self, Self::Quarantined)
  }
}
