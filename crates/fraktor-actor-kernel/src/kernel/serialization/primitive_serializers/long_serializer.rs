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

//! Serialization of a 64-bit integer.

use alloc::vec::Vec;

use crate::kernel::{bytes::ByteBuffer, message::Message};

use super::super::{
  ByteBufferSerializer, DeserializeContext, NullSerializer, SerializableType, SerializationError, Serializer,
  SerializerId,
};

/// The built-in serializer for `i64`, written as 8 little-endian bytes.
///
/// The byte-array form is always little-endian. The buffer form follows the
/// byte order of the buffer, as Pekko's `LongSerializer` does.
pub(in super::super) struct LongSerializer {
  id: SerializerId,
}

impl LongSerializer {
  pub(in super::super) const NAME: &'static str = "org.apache.pekko.serialization.LongSerializer";
  // The key of this serializer in Pekko's `serialization-identifiers`.
  pub(in super::super) const IDENTIFIER_KEY: &'static str = "primitive-long";

  pub(in super::super) const fn new(id: SerializerId) -> Self {
    Self { id }
  }

  fn payload(message: &Message) -> Result<i64, SerializationError> {
    if NullSerializer::is_null_message(message) {
      return Ok(0);
    }
    message.downcast_ref::<i64>().copied().ok_or_else(|| SerializationError::class_cast(message, "java.lang.Long"))
  }
}

impl Serializer for LongSerializer {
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
    Ok(Self::payload(message)?.to_le_bytes().to_vec())
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    let head = bytes.first_chunk::<8>().ok_or_else(|| SerializationError::index_out_of_bounds(7, bytes.len()))?;
    Ok(Message::new(i64::from_le_bytes(*head)))
  }

  fn as_byte_buffer(&self) -> Option<&dyn ByteBufferSerializer> {
    Some(self)
  }
}

impl ByteBufferSerializer for LongSerializer {
  fn to_binary_into(&self, message: &Message, buffer: &mut ByteBuffer) -> Result<(), SerializationError> {
    buffer.put_i64(Self::payload(message)?).map_err(SerializationError::from)
  }

  fn deserialize_binary_buffer(
    &self,
    buffer: &mut ByteBuffer,
    _manifest: &str,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(buffer.get_i64()?))
  }
}
