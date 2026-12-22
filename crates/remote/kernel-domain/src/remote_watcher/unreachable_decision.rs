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

//! Decision produced when a remote node is observed unreachable during a reap cycle
//! (`RemoteWatcher.scala:179-207,239-260`).

/// Outcome of evaluating an unreachable observation for a remote node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnreachableDecision {
  /// The node has zero watched actors; do not emit `AddressTerminated` or quarantine.
  IgnoredUnwatched,
  /// First unreachable transition for a watched node: emit `AddressTerminated` once,
  /// and trigger quarantine when `trigger_quarantine` is `true`.
  EmitAddressTerminated {
    /// Whether the watcher should request quarantine for the node's known UID.
    trigger_quarantine: bool,
  },
  /// The node was already marked unreachable; suppress duplicate `AddressTerminated`.
  AlreadyUnreachable,
  /// The node was already quarantined; suppress duplicate `AddressTerminated`.
  AlreadyQuarantined,
}

impl UnreachableDecision {
  /// Returns `true` iff `AddressTerminated` must be emitted for this transition.
  #[must_use]
  pub const fn emits_address_terminated(&self) -> bool {
    matches!(self, Self::EmitAddressTerminated { .. })
  }

  /// Returns `true` iff quarantine must be triggered for this transition.
  #[must_use]
  pub const fn triggers_quarantine(&self) -> bool {
    matches!(self, Self::EmitAddressTerminated { trigger_quarantine: true })
  }
}
