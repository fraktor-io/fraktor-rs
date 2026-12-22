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

//! Decision produced when a remote node becomes reachable again
//! (`RemoteWatcher.scala:179-207`).

/// Outcome of a re-reachable observation for a tracked remote node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryDecision {
  /// The node was unreachable (and not quarantined) and is now restored to reachable.
  Recovered,
  /// The node was already reachable.
  AlreadyReachable,
  /// The node is quarantined; re-reachable recovery is blocked.
  BlockedByQuarantine,
}

impl RecoveryDecision {
  /// Returns `true` iff this transition cleared an unreachable status.
  #[must_use]
  pub const fn cleared_unreachable(&self) -> bool {
    matches!(self, Self::Recovered)
  }
}
