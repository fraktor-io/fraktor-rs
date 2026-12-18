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

//! How the test kit's warning about a dead letter names it.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::dispatch::SystemMessage;

/// The kind of a dead letter, as Pekko's `TestEventListener` tells them
/// apart when it warns about one (`TestEventListener.scala:575-577`).
///
/// Test support only, and not a public API promise. The kernel classifies
/// the dead letter, because the test needs facts that stay inside it: a
/// system message is internal to the kernel, and so is the test for a
/// dead letters handle. The test kit turns the kind into the warning's
/// text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeadLetterKind {
  /// The message is a system message (`msg.isInstanceOf[SystemMessage]`):
  /// `received dead system message: <msg>`.
  SystemMessage,
  /// The sender is this system's dead letters handle, as when the message was sent
  /// without a sender (`snd eq context.system.deadLetters`):
  /// `received dead letter: <msg>`.
  WithoutSender,
  /// Any other dead letter: `received dead letter from <sender>: <msg>`.
  WithSender,
}

impl DeadLetterKind {
  /// Classifies a dead letter for the test logger. `Terminate` has no warning.
  pub fn classify(dead_letter: &DeadLetter, local_dead_letters: &ActorRef) -> Option<Self> {
    match dead_letter.message().downcast_ref::<SystemMessage>() {
      | Some(SystemMessage::Terminate) => None,
      | Some(_) => Some(Self::SystemMessage),
      | None if dead_letter.sender() == local_dead_letters => Some(Self::WithoutSender),
      | None => Some(Self::WithSender),
    }
  }
}
