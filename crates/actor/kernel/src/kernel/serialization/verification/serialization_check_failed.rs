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

//! The failure of a message that a system could not serialize and read back.

use alloc::string::String;
use core::{error::Error, fmt};

use crate::kernel::{message::Message, serialization::SerializationError};

/// A message that did not survive the check of
/// [`with_serialize_messages`](crate::kernel::serialization::SerializationSettings::with_serialize_messages).
///
/// Mirrors `org.apache.pekko.actor.dungeon.SerializationCheckFailedException`.
/// It is the cause of the error that the cell of the recipient logs. The
/// message itself is not delivered.
#[derive(Clone, Debug)]
pub struct SerializationCheckFailed {
  message: Message,
  type_name: String,
  cause: SerializationError,
}

impl SerializationCheckFailed {
  // `type_name` is the registered name of the message, or else its Rust path.
  pub(super) const fn new(message: Message, type_name: String, cause: SerializationError) -> Self {
    Self { message, type_name, cause }
  }

  /// Returns the message that failed the check, without a `DeadLetter` around it.
  pub const fn message(&self) -> &Message {
    &self.message
  }

  /// Returns why the message could not be written or read back.
  pub const fn cause(&self) -> &SerializationError {
    &self.cause
  }
}

impl fmt::Display for SerializationCheckFailed {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      formatter,
      "Failed to serialize and deserialize message of type {} for testing. To avoid this error, either disable \
       'pekko.actor.serialize-messages', mark the message with \
       'org.apache.pekko.actor.NoSerializationVerificationNeeded', or configure serialization to support this message",
      self.type_name
    )
  }
}

impl Error for SerializationCheckFailed {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&self.cause)
  }
}
