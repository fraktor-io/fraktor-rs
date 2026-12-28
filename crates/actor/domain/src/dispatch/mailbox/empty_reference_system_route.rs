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

//! Pure routing decision for a system message sent to a reference that names no actor, or to
//! dead letters.

use super::ClosedSystemMessageKind;

/// What an empty reference, or dead letters, does with a system message.
///
/// Translates `crates/actor/kernel/specs/boundary/empty_ref_system_message_boundary.qnt`, the model of
/// `EmptyLocalActorRef.sendSystemMessage` (`ActorRef.scala:651-654, 665-692`). Its `specialHandle`
/// names `deadLetters` as the sender, and its answer is ignored. So a message that it does not
/// handle is not published, unlike an ordinary message told to the reference. `DeadLetterActorRef`
/// inherits all of it but the answer to a `Watch` (`ActorRef.scala:705-706, 717-724`).
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum EmptyReferenceSystemRoute {
  /// Neither answer nor publish.
  Ignore,
  /// Answer the watcher with `DeathWatchNotification(watchee, false, false)`.
  ReplyDeathWatchNotification,
  /// Publish `SuppressedDeadLetter(msg, sender = deadLetters, recipient = the reference)`.
  PublishSuppressedDeadLetter,
}

impl EmptyReferenceSystemRoute {
  /// Decides what becomes of a system message of `kind`.
  ///
  /// `is_watchee` says whether the reference is the watchee of a `Watch`, and
  /// `is_watcher` whether it is the watcher. Every other kind ignores both.
  #[must_use]
  pub const fn decide(kind: ClosedSystemMessageKind, is_watchee: bool, is_watcher: bool) -> Self {
    match kind {
      | ClosedSystemMessageKind::Watch => {
        if is_watchee && !is_watcher {
          Self::ReplyDeathWatchNotification
        } else {
          Self::Ignore
        }
      },
      | ClosedSystemMessageKind::Terminate | ClosedSystemMessageKind::DeathWatchNotification => {
        Self::PublishSuppressedDeadLetter
      },
      | ClosedSystemMessageKind::Unwatch
      | ClosedSystemMessageKind::Create
      | ClosedSystemMessageKind::Suspend
      | ClosedSystemMessageKind::Resume
      | ClosedSystemMessageKind::Recreate
      | ClosedSystemMessageKind::Failed
      | ClosedSystemMessageKind::Supervise => Self::Ignore,
    }
  }

  /// Decides what becomes of a system message of `kind` sent to dead letters.
  ///
  /// `is_watchee` and `is_watcher` say whether dead letters are that end of a
  /// `Watch`. They answer one that names them on neither side, for any watchee
  /// (`ActorRef.scala:717-722`), and treat every other kind as
  /// [`decide`](Self::decide) does (`:723`).
  #[must_use]
  pub const fn decide_at_dead_letters(kind: ClosedSystemMessageKind, is_watchee: bool, is_watcher: bool) -> Self {
    if !matches!(kind, ClosedSystemMessageKind::Watch) {
      return Self::decide(kind, is_watchee, is_watcher);
    }
    if is_watchee || is_watcher {
      Self::Ignore
    } else {
      Self::ReplyDeathWatchNotification
    }
  }
}
