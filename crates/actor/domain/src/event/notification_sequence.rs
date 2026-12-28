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

#[cfg(test)]
#[path = "notification_sequence_test.rs"]
mod tests;

/// Whether the actor event bus unsubscriber can process its next notification.
///
/// Removing a classifier consumes a sequence number without sending a message
/// (Pekko v2.0.0, `EventBus.scala:293-295,332-364`). The unsubscriber waits
/// for that missing number and stashes all later Register and Unregister
/// messages (`ActorClassificationUnsubscriber.scala:35-64`).
#[derive(Clone, Copy)]
pub enum NotificationSequence {
  /// Every preceding sequence number has a corresponding message.
  InOrder,
  /// A missing message prevents further watch changes through notifications.
  Blocked,
}

impl NotificationSequence {
  /// Advances past the classifier removal that precedes pair removals.
  pub const fn after_dissociation(self, removed_classifier: bool) -> Self {
    if removed_classifier {
      Self::Blocked
    } else {
      self
    }
  }

  /// Whether Register and Unregister can update the watch set.
  pub const fn processes_notifications(self) -> bool {
    matches!(self, Self::InOrder)
  }

  /// Whether an Unregister message produces an unregistered-watch Debug event.
  pub const fn emits_unregister_debug(self, debug_enabled: bool) -> bool {
    debug_enabled && self.processes_notifications()
  }
}
