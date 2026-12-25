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

//! Classification of system messages that reach a closed mailbox.

/// The kind of a system message handed to a closed mailbox's refused route.
///
/// Mirrors the variants of `org.apache.pekko.dispatch.sysmsg.SystemMessage`
/// that `DeadLetterActorRef` and the closed-mailbox route distinguish
/// (`crates/actor/bundle/specs/interface/closed_mailbox_routing_contract.qnt`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ClosedSystemMessageKind {
  /// Start the actor (`Create`).
  Create,
  /// Suspend the actor (`Suspend`).
  Suspend,
  /// Undo one suspend (`Resume`).
  Resume,
  /// Restart the actor (`Recreate`).
  Recreate,
  /// Child failure report (`Failed`).
  Failed,
  /// Stop the actor (`Terminate`).
  Terminate,
  /// Point a deferred child (`Supervise`).
  Supervise,
  /// Register a watcher (`Watch`).
  Watch,
  /// Remove a watcher (`Unwatch`).
  Unwatch,
  /// Deliver a termination notice (`DeathWatchNotification`).
  DeathWatchNotification,
}
