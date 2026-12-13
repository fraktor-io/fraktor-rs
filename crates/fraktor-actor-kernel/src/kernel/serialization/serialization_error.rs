// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An error raised when writing or reading a serialized message.

use alloc::{
  format,
  string::{String, ToString},
};
use core::{error::Error, fmt};

use crate::kernel::{bytes::ByteBufferError, message::Message};

use super::SerializationErrorKind;

/// A serialization failure with its category and diagnostic message.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SerializationError {
  kind: SerializationErrorKind,
  message: String,
}

impl SerializationError {
  /// Creates a serialization failure.
  pub fn new(kind: SerializationErrorKind, message: impl Into<String>) -> Self {
    Self { kind, message: message.into() }
  }

  // A built-in serializer was given a payload of another type, where Pekko's
  // unboxing throws `ClassCastException`.
  pub(super) fn class_cast(message: &Message, target: &str) -> Self {
    Self::new(
      SerializationErrorKind::ClassCast,
      format!("class [{}] cannot be cast to class [{target}]", message.payload_type_name()),
    )
  }

  // A fixed-width reader was given fewer bytes than it reads, where Pekko's
  // array access throws `ArrayIndexOutOfBoundsException` at `index`.
  pub(super) fn index_out_of_bounds(index: usize, length: usize) -> Self {
    Self::new(SerializationErrorKind::ArrayUnderflow, format!("Index {index} out of bounds for length {length}"))
  }

  /// Returns the category of the failure.
  pub const fn kind(&self) -> SerializationErrorKind {
    self.kind
  }

  /// Returns the diagnostic message.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for SerializationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl Error for SerializationError {}

impl From<ByteBufferError> for SerializationError {
  fn from(error: ByteBufferError) -> Self {
    let kind = match error {
      | ByteBufferError::Overflow => SerializationErrorKind::BufferOverflow,
      | ByteBufferError::Underflow => SerializationErrorKind::BufferUnderflow,
    };
    Self::new(kind, error.to_string())
  }
}
