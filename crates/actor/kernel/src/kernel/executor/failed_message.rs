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

//! The message whose handling failed, kept as one record.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// The failed message an actor cell keeps while a failure is handled.
///
/// Mirrors Pekko's `currentMessage`: the envelope whose handling failed,
/// whose sender lifecycle hooks see as `sender()`, whose payload
/// `pre_restart` receives, and whose type a `PreRestartException` names.
/// The sender and the message live in one value so neither can be written
/// or left behind on its own.
#[derive(Clone)]
pub(crate) struct FailedMessage {
  /// The sender of the failed message.
  pub(crate) sender: ActorRef,
  /// The message whose handling failed, when retained for `pre_restart`.
  pub(crate) message: Option<Message>,
  /// The delivery identifier assigned when the message was handed to the
  /// behaviour, so `stash()` inside `pre_restart` or `post_stop_with_context`
  /// detects double-stashing of a message already stashed during `receive`.
  pub(crate) delivery: u64,
  /// The payload type name of the failed message, always recorded for
  /// `PreRestartException` diagnostics even when `message` was not retained.
  pub(crate) message_type: &'static str,
  /// Whether the retained envelope came from a child's system failure.
  pub(crate) is_child_failure: bool,
}

impl FailedMessage {
  /// Records `message` from `sender`, which the cell itself handled.
  pub(crate) fn new(sender: ActorRef, message: Message, delivery: u64) -> Self {
    Self {
      sender,
      message_type: message.payload_type_name(),
      message: Some(message),
      delivery,
      is_child_failure: false,
    }
  }
}
