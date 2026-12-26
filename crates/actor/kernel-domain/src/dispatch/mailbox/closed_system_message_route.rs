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

//! Pure routing decision table for system messages arriving at a closed mailbox.

use super::ClosedSystemMessageKind;

/// The routing decision for a system message refused by a closed mailbox.
///
/// Translates the pure routing rules of
/// `crates/actor/kernel/specs/interface/closed_mailbox_routing_contract.qnt`:
/// - `Watch` (when neither watchee nor watcher is `deadLetters`) answers with
///   `DeathWatchNotification(watchee, false, false)` and publishes no dead letter.
/// - `Unwatch` (and a `Watch` involving `deadLetters`) is ignored silently.
/// - `Terminate` and `DeathWatchNotification` are suppressed and published as
///   `SuppressedDeadLetter(msg, sender = recipient, recipient = deadLetters)`.
/// - Every other system message (`Create`, `Suspend`, `Resume`, `Recreate`,
///   `Failed`, `Supervise`) is published as a plain
///   `DeadLetter(msg, sender = recipient, recipient = recipient)`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ClosedSystemMessageRoute {
  /// Answer the watcher with `DeathWatchNotification(watchee, existence_confirmed, address_terminated)`.
  ReplyDeathWatchNotification {
    /// Whether the watchee existed when the watch arrived (`false` for a closed mailbox).
    existence_confirmed: bool,
    /// Whether the address terminated (`false` for a local closed mailbox).
    address_terminated: bool,
  },
  /// Drop silently without emitting a notice or dead letter.
  Ignore,
  /// Publish as `SuppressedDeadLetter(msg, sender = child, recipient = deadLetters)`.
  PublishSuppressedDeadLetter,
  /// Publish as plain `DeadLetter(msg, sender = child, recipient = child)`.
  PublishPlainDeadLetter,
}

impl ClosedSystemMessageRoute {
  /// Decides how a closed mailbox routes a system message of `kind`.
  #[must_use]
  pub const fn decide(kind: ClosedSystemMessageKind, watch_involves_dead_letters: bool) -> Self {
    match kind {
      | ClosedSystemMessageKind::Watch => {
        if watch_involves_dead_letters {
          Self::Ignore
        } else {
          Self::ReplyDeathWatchNotification { existence_confirmed: false, address_terminated: false }
        }
      },
      | ClosedSystemMessageKind::Unwatch => Self::Ignore,
      | ClosedSystemMessageKind::Terminate | ClosedSystemMessageKind::DeathWatchNotification => {
        Self::PublishSuppressedDeadLetter
      },
      | ClosedSystemMessageKind::Create
      | ClosedSystemMessageKind::Suspend
      | ClosedSystemMessageKind::Resume
      | ClosedSystemMessageKind::Recreate
      | ClosedSystemMessageKind::Failed
      | ClosedSystemMessageKind::Supervise => Self::PublishPlainDeadLetter,
    }
  }

  /// Returns whether a dead-lettered system message of `kind` is published as
  /// `SuppressedDeadLetter` (`true`) rather than a plain `DeadLetter` (`false`).
  #[must_use]
  pub const fn is_suppressed_system_dead_letter(kind: ClosedSystemMessageKind) -> bool {
    matches!(kind, ClosedSystemMessageKind::Terminate | ClosedSystemMessageKind::DeathWatchNotification)
  }
}
