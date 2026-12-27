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

//! Pure routing decision for a system message sent to a reference that names no actor.

use super::ClosedSystemMessageKind;

/// What an empty reference does with a system message.
///
/// Translates `crates/actor/kernel/specs/boundary/empty_ref_system_message_boundary.qnt`, the model of
/// `EmptyLocalActorRef.sendSystemMessage` (`ActorRef.scala:651-654, 665-692`). Its `specialHandle`
/// names `deadLetters` as the sender, and its answer is ignored. So a message that it does not
/// handle is not published, unlike an ordinary message told to the reference.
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
}
