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

//! Access to the application value of a transport envelope.

use super::{Message, MessageCast};
use crate::kernel::serialization::SerializationError;

/// A transport that lets a serializer read its message and keeps it.
///
/// Every reader of a Pekko message holds a reference to one object, so checking the message for one
/// receiver takes nothing from the next one. Typed messages need only be `Send`. The registered type
/// restores the `Sync` bound before the serializer can share the value as a `Message`.
#[doc(hidden)]
pub trait MessageTransport {
  /// Returns a handle on the application value, which stays in the transport for its other readers.
  /// `None` when the value is gone or is not of the type of `cast`.
  fn share(&self, cast: MessageCast) -> Option<Message>;

  /// Wraps the decoded value for the receiving actor, whoever else holds it.
  ///
  /// # Errors
  ///
  /// Returns an error when the protocol of the actor does not take the type of `decoded`.
  fn rewrap(&self, decoded: Message, cast: MessageCast) -> Result<Message, SerializationError>;
}
