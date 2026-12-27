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

//! What a provider does with its own envelopes among the dead letters.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::message::Message;

/// Takes a message out of the envelope of a transport, so that the dead letter names the message itself, its
/// sender and its recipient.
///
/// Mirrors what `RemoteDeadLetterActorRef` adds to the dead letters reference
/// (`RemoteActorRefProvider.scala:109-152`).
pub trait DeadLetterUnwrapper: Send + Sync {
  /// Returns the dead letter that `message` stands for, or `None` when it is no envelope.
  ///
  /// `message` is what was sent to the dead letters, or what the `DeadLetter` that was sent there carries.
  /// `dead_letters` stands for a sender or a recipient that the envelope does not name.
  fn unwrap(&self, message: &Message, dead_letters: &ActorRef) -> Option<DeadLetter>;
}
