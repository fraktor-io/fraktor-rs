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

//! Where the message of a [`CarriedMessage`](super::CarriedMessage) is.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::message::{Message, MessageCast};

/// The state of an envelope's message.
///
/// A reader takes the message out to read it with no lock held, so besides
/// being in the envelope or gone for good, the message can be lent out; a
/// reader that finds it lent out waits for it to come back.
pub(crate) enum CarriedSlot<T> {
  /// The message is in the envelope.
  Inside(Held<T>),
  /// A reader has the message and puts it back when it is done.
  Lent,
  /// The message was taken for good, or the envelope never had one.
  Empty,
}

/// How an envelope holds its message.
pub(crate) enum Held<T> {
  /// The envelope alone has the message.
  Owned(T),
  /// A serializer was shown the message, and it or a report of its failure may still hold it.
  Shared(Box<SharedMessage>),
}

/// A message with the way to its value.
pub(crate) struct SharedMessage {
  pub(crate) message: Message,
  pub(crate) cast: MessageCast,
}
