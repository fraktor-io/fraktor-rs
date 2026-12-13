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

//! The serializer interface for reading or writing a byte buffer directly.

use crate::kernel::{bytes::ByteBuffer, message::Message};

use super::{DeserializeContext, SerializationError, Serializer};

/// A serializer that reads and writes at the cursor of a byte buffer.
pub trait ByteBufferSerializer: Serializer {
  /// Writes the message at the buffer's current position.
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError>;

  /// Reads the message from the buffer's current position with its manifest.
  #[expect(clippy::wrong_self_convention, reason = "matches the Pekko ByteBufferSerializer operation")]
  fn from_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    manifest: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError>;
}
