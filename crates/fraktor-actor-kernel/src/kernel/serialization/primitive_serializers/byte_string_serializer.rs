// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Serialization of a byte string as its contiguous bytes.

use alloc::vec::Vec;

use crate::kernel::{
  bytes::{byte_string::ByteString, ByteBuffer, ByteBufferError},
  message::Message,
};

use super::super::{
  ByteBufferSerializer, DeserializeContext, NullSerializer, SerializableType, SerializationError,
  SerializationErrorKind, Serializer, SerializerId,
};

/// The built-in serializer for `ByteString`, written as its bytes in order.
///
/// Every representation is written contiguously and read back as one array.
/// Writing into a buffer copies the bytes that fit before reporting an
/// overflow, as Pekko's `ByteStringSerializer` does with `copyToBuffer`.
pub(in super::super) struct ByteStringSerializer {
  id: SerializerId,
}

impl ByteStringSerializer {
  pub(in super::super) const NAME: &'static str = "org.apache.pekko.serialization.ByteStringSerializer";
  // The key of this serializer in Pekko's `serialization-identifiers`.
  pub(in super::super) const IDENTIFIER_KEY: &'static str = "primitive-bytestring";

  pub(in super::super) const fn new(id: SerializerId) -> Self {
    Self { id }
  }

  fn payload(message: &Message) -> Result<&ByteString, SerializationError> {
    if NullSerializer::is_null_message(message) {
      return Err(SerializationError::new(SerializationErrorKind::NullPointer, "a null message is not a byte string"));
    }
    message
      .downcast_ref::<ByteString>()
      .ok_or_else(|| SerializationError::class_cast(message, "org.apache.pekko.util.ByteString"))
  }

  fn decode(bytes: &[u8]) -> Message {
    Message::new(ByteString::from_array(bytes, 0, bytes.len()))
  }
}

impl Serializer for ByteStringSerializer {
  fn identifier(&self) -> SerializerId {
    self.id
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Self::payload(message)?.to_vec())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Self::decode(bytes))
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for ByteStringSerializer {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    for chunk in Self::payload(message)?.as_byte_slices() {
      let fits = chunk.len().min(buffer.remaining());
      buffer.put_slice(&chunk[..fits])?;
      if fits < chunk.len() {
        return Err(SerializationError::from(ByteBufferError::Overflow));
      }
    }
    Ok(())
  }

  fn deserialize_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Self::decode(buffer.take_remaining()))
  }
}
